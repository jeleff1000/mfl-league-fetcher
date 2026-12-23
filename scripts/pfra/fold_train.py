"""PFRA handwritten-form digit reader: train ONE held-out fold model (fleet job, pfra_fold_train.yml).

Folds split by GAME: game g is held out of fold k of partition P when hash(P, g) % 5 == k. Each page therefore has,
per partition, exactly one model that never trained on it; two partitions = two independent held-out reads, which is
what the landing rules require for cells no printed total covers (non-max long, sacks).

Input bundle (release asset, built by the private repo's fis_grid/fold_bundle.py): X uint8 N x 48 x 160, y, game,
page, src (vision | pseudo). Init weights: crnn_ed0.pt. Output: <out>/model.pt + <out>/report.json (held-out exact on
src=vision cells of held-out games; eval_llm = held-out src=llm_cover cells, init model at epoch -1 vs the new one at
the last epoch - the rollout gate inside the run; heldout game list).

    python scripts/pfra/fold_train.py --bundle fold_bundle.npz --init crnn_ed0.pt --partition a --fold 0 --out out
"""
from __future__ import annotations

import argparse
import hashlib
import json
import time
from pathlib import Path

import cv2
import numpy as np
import torch
import torch.nn as nn

# Model: identical to the private repo's fis_grid/crnn.py (weights are exchanged between the two).
VOC = "0123456789.-/"
C2I = {c: i + 1 for i, c in enumerate(VOC)}
CH, CW = 48, 160
K = 5


class CRNN(nn.Module):
    def __init__(s):
        super().__init__()

        def blk(i, o, p):
            return [nn.Conv2d(i, o, 3, padding=1), nn.BatchNorm2d(o), nn.ReLU()] + ([nn.MaxPool2d(p)] if p else [])
        s.cnn = nn.Sequential(*blk(1, 32, 2), *blk(32, 64, 2), *blk(64, 128, (2, 1)), *blk(128, 128, (2, 1)), *blk(128, 128, (3, 1)))
        s.rnn = nn.GRU(128, 96, bidirectional=True, batch_first=True)
        s.fc = nn.Linear(192, len(VOC) + 1)

    def forward(s, x):
        f = s.cnn(x).squeeze(2).permute(0, 2, 1)
        o, _ = s.rnn(f)
        return s.fc(o)


def decode(lp):
    out = []
    for seq in lp.argmax(-1).tolist():
        s, p = [], 0
        for k in seq:
            if k != p and k:
                s.append(VOC[k - 1])
            p = k
        out.append("".join(s))
    return out


def to_tensor(imgs):
    a = np.stack(imgs).astype(np.float32) / 255.
    return torch.from_numpy(1 - a)[:, None]


def augment(im, rng):
    h, w = im.shape
    a = rng.uniform(-3, 3); sc = rng.uniform(0.9, 1.1); sh = rng.uniform(-0.15, 0.15)
    M = cv2.getRotationMatrix2D((w / 2, h / 2), a, sc); M[0, 1] += sh; M[0, 2] += rng.uniform(-6, 6); M[1, 2] += rng.uniform(-3, 3)
    im = cv2.warpAffine(im, M, (w, h), borderValue=255)
    if rng.random() < 0.3:
        im = cv2.erode(im, np.ones((2, 2), np.uint8))
    elif rng.random() < 0.3:
        im = cv2.dilate(im, np.ones((2, 2), np.uint8))
    g = rng.uniform(0.6, 1.4)
    return np.clip(255 - (255 - im.astype(np.float32)) * g + rng.normal(0, 6, im.shape), 0, 255).astype(np.uint8)


def fold_of(partition: str, game: str) -> int:
    return int(hashlib.sha256(f"{partition}|{game}".encode()).hexdigest(), 16) % K


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bundle", required=True); ap.add_argument("--init", required=True)
    ap.add_argument("--partition", required=True, choices=["a", "b", "all"]); ap.add_argument("--fold", type=int, required=True)
    ap.add_argument("--epochs", type=int, default=5); ap.add_argument("--out", required=True)
    ap.add_argument("--threads", type=int, default=4); ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--lr", type=float, default=1e-3, help="peak learning rate (a fine-tune pilot from the production reader: "
                    "1e-4 - 1e-3 restarts a settled reader, -0.65 pts on the test set 12-22)")
    ap.add_argument("--clean", type=int, default=0, help="1 = printed rules out of every box first (crop_clean.py; the "
                    "grid worker's --clean reads the same kind of box)")
    a = ap.parse_args()
    torch.set_num_threads(a.threads)
    seed = {"a": 0, "b": 1, "all": 2}[a.partition] * 10 + a.fold
    rng = np.random.default_rng(seed); torch.manual_seed(seed)
    z = np.load(a.bundle)
    X, y, game, src = z["X"], z["y"], z["game"], z["src"]
    if a.clean:                      # FORM STAGE 2 (12-22): train on rule-free boxes - in place, one box at a time
        import sys
        sys.path.insert(0, str(Path(__file__).resolve().parent))      # scripts/pfra, also under python -I
        from crop_clean import clean
        X = np.array(X)
        for i in range(len(X)):
            X[i] = clean(X[i])
        print("clean: printed rules removed from", len(X), "boxes", flush=True)
    # partition 'all' = the MAIN reader: trains on every label, nothing held out (its test number is in-sample;
    # judge it by the a/b held-out models trained on the same bundle)
    held = np.zeros(len(game), bool) if a.partition == "all" else np.array([fold_of(a.partition, g) == a.fold for g in game])
    tr = np.where(~held)[0]; te = np.where((held | (a.partition == "all")) & (src == "vision"))[0]
    # the rollout gate IN the run (12-12): held-out LLM-checked cells of this fold's games - epoch -1 scores the init model
    # (the reader in production), the last epoch the new one, on the same unseen cells
    te_llm = np.where(held & (src == "llm_cover"))[0]
    if a.limit:
        tr = rng.choice(tr, min(a.limit, len(tr)), replace=False)
    print(f"partition {a.partition} fold {a.fold}: train {len(tr)}  held-out games {len(set(game[held]))}  test cells {len(te)}", flush=True)
    net = CRNN(); net.load_state_dict(torch.load(a.init, map_location="cpu"))
    BS = 64
    opt = torch.optim.AdamW(net.parameters(), a.lr, weight_decay=1e-4); ctc = nn.CTCLoss(zero_infinity=True)
    steps = a.epochs * ((len(tr) + BS - 1) // BS)
    sched = torch.optim.lr_scheduler.OneCycleLR(opt, a.lr, total_steps=steps, pct_start=0.15)

    def evaluate(ix=None):
        ix = te if ix is None else ix
        if not len(ix):
            return None
        net.eval(); P = []
        with torch.no_grad():
            for i in range(0, len(ix), 256):
                P += decode(net(to_tensor(list(X[ix[i:i + 256]]))).log_softmax(-1))
        net.train(); P = np.array(P); Y = y[ix]; nz = Y != ""
        return {"n": int(len(ix)), "exact": round(float((P == Y).mean()), 4), "nonempty_exact": round(float((P[nz] == Y[nz]).mean()), 4)}

    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    t0 = time.time(); hist = [{"epoch": -1, "eval": evaluate(), "eval_llm": evaluate(te_llm)}]
    print(hist[-1], flush=True)
    net.train()
    for ep in range(a.epochs):
        idx = rng.permutation(tr); L = 0.0
        for i in range(0, len(idx), BS):
            b = idx[i:i + BS]
            x = to_tensor([augment(X[k], rng) for k in b])
            tg = [torch.tensor([C2I[c] for c in y[k]], dtype=torch.long) for k in b]
            lp = net(x).log_softmax(-1).permute(1, 0, 2)
            loss = ctc(lp, torch.cat(tg) if any(len(t) for t in tg) else torch.zeros(0, dtype=torch.long),
                       torch.full((len(b),), lp.shape[0], dtype=torch.long), torch.tensor([len(t) for t in tg]))
            opt.zero_grad(); loss.backward(); opt.step(); sched.step(); L += loss.item()
        last = ep == a.epochs - 1
        hist.append({"epoch": ep, "loss": round(L, 1), "eval": evaluate(), "eval_llm": evaluate(te_llm) if last else None,
                     "sec": round(time.time() - t0)})
        print(hist[-1], flush=True)
    torch.save(net.state_dict(), out / "model.pt")  # last epoch: no selection on the held-out cells (they stay unseen)
    json.dump({"partition": a.partition, "fold": a.fold, "k": K, "epochs": a.epochs, "train_cells": int(len(tr)),
               "heldout_games": sorted(set(game[held].tolist())), "history": hist}, open(out / "report.json", "w"), indent=1)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
