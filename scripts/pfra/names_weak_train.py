"""PFRA handwritten-form NAME reader trained without name labels (fleet job, pfra_names_train.yml).

Each name crop's true text is one of its game's roster players' written forms (candidates in the bundle).
Phase 1 (bundle has SX/SY): supervised CTC on synthetic handwriting/typewriter renders of those forms - the warm
start (marginal training from scratch stayed at chance, v1). Loss = -log sum over the
candidates of P(candidate | crop) under CTC: the model learns letters because the candidate sets differ game to game.
Crops that also carry a vision-read name (`test`) are scored, never trained toward: held-out roster top-1 each epoch.

Bundle (release asset, built by the private repo's fis_grid/names_weak.py): X uint8 N x 48 x 192, cand ('|'-joined),
test, key, game.  Output: <out>/model.pt + <out>/report.json.

    python scripts/pfra/names_weak_train.py --bundle names_bundle.npz --seed 0 --epochs 8 --out out
"""
from __future__ import annotations

import argparse
import json
import re
import time
from pathlib import Path

import cv2
import numpy as np
import torch
import torch.nn as nn
import torch.nn.functional as F

# Model: identical to the private repo's fis_grid/train_names.py NCRNN (weights are exchanged between the two).
NV = "ABCDEFGHIJKLMNOPQRSTUVWXYZ .'-,"
C2I = {c: i + 1 for i, c in enumerate(NV)}


class NCRNN(nn.Module):
    def __init__(s):
        super().__init__()

        def blk(i, o, p):
            return [nn.Conv2d(i, o, 3, padding=1), nn.BatchNorm2d(o), nn.ReLU()] + ([nn.MaxPool2d(p)] if p else [])
        s.cnn = nn.Sequential(*blk(1, 32, 2), *blk(32, 64, 2), *blk(64, 128, (2, 1)), *blk(128, 128, (2, 1)), *blk(128, 128, (3, 1)))
        s.rnn = nn.GRU(128, 128, bidirectional=True, batch_first=True, num_layers=2)
        s.fc = nn.Linear(256, len(NV) + 1)

    def forward(s, x):
        f = s.cnn(x).squeeze(2).permute(0, 2, 1)
        o, _ = s.rnn(f)
        return s.fc(o)


def to_tensor(imgs):
    a = np.stack(imgs).astype(np.float32) / 255.
    return torch.from_numpy(1 - a)[:, None]


def augment(im, rng):
    h, w = im.shape
    a = rng.uniform(-3, 3); sc = rng.uniform(0.9, 1.1); sh = rng.uniform(-0.15, 0.15)
    M = cv2.getRotationMatrix2D((w / 2, h / 2), a, sc); M[0, 1] += sh; M[0, 2] += rng.uniform(-6, 6); M[1, 2] += rng.uniform(-3, 3)
    im = cv2.warpAffine(np.ascontiguousarray(im), M, (w, h), borderValue=255)
    if rng.random() < 0.3:
        im = cv2.erode(im, np.ones((2, 2), np.uint8))
    elif rng.random() < 0.3:
        im = cv2.dilate(im, np.ones((2, 2), np.uint8))
    g = rng.uniform(0.6, 1.4)
    return np.clip(255 - (255 - im.astype(np.float32)) * g + rng.normal(0, 6, im.shape), 0, 255).astype(np.uint8)


def surname(s: str) -> str:
    t = re.findall(r"[A-Za-z']+", str(s or ""))
    return t[-1].replace("'", "").upper() if t else ""


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bundle", required=True); ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--epochs", type=int, default=8); ap.add_argument("--out", required=True)
    ap.add_argument("--threads", type=int, default=4); ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--bs", type=int, default=16)
    ap.add_argument("--synth-epochs", type=int, default=3)
    ap.add_argument("--weak-lr", type=float, default=3e-4)
    a = ap.parse_args()
    torch.set_num_threads(a.threads); torch.manual_seed(a.seed)
    rng = np.random.default_rng(a.seed)
    z = np.load(a.bundle)
    X, cand, test = z["X"], [c.split("|") for c in z["cand"]], z["test"]
    tr = np.arange(len(X)) if not a.limit else rng.choice(len(X), a.limit, replace=False)
    te = np.where(test != "")[0]
    enc = {}

    def tg_of(s):
        if s not in enc:
            enc[s] = torch.tensor([C2I[c] for c in s], dtype=torch.long)
        return enc[s]

    def ll_of(lp, rows):
        """lp: T x B x V; rows: per batch item its candidate list -> (owner index, log-likelihood) flat."""
        owner, tg, tl = [], [], []
        for j, cs in enumerate(rows):
            for s in cs:
                owner.append(j); t = tg_of(s); tg.append(t); tl.append(len(t))
        o = torch.tensor(owner)
        T = lp.shape[0]
        l = F.ctc_loss(lp[:, o, :], torch.cat(tg), torch.full((len(o),), T, dtype=torch.long), torch.tensor(tl),
                       reduction="none", zero_infinity=False)
        # a candidate that cannot align (inf loss) is IMPOSSIBLE, not free: zero_infinity=True turned it into the
        # best score and collapsed v2's weak phase to 0% (2026-12-06)
        return o, torch.where(torch.isfinite(l), -l, torch.full_like(l, -1e4))

    net = NCRNN()

    def evaluate():
        net.eval(); ok = []
        with torch.no_grad():
            for i in range(0, len(te), 64):
                b = te[i:i + 64]
                lp = net(to_tensor(list(X[b]))).log_softmax(-1).permute(1, 0, 2)
                o, ll = ll_of(lp, [cand[k] for k in b])
                for j, k in enumerate(b):
                    s = ll[o == j].numpy(); ok.append(surname(cand[k][int(np.argmax(s))]) == surname(test[k]))
        net.train(); return round(float(np.mean(ok)), 4)

    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    hist = [{"epoch": -1, "test_top1": evaluate()}]; print(hist[-1], flush=True)
    t0 = time.time(); net.train()
    # phase 1 (warm start): supervised CTC on synthetic handwriting/typewriter renders of the roster written forms
    if "SX" in z.files and a.synth_epochs:
        SX, SY = z["SX"], z["SY"]
        ctc = nn.CTCLoss(zero_infinity=True)
        o1 = torch.optim.AdamW(net.parameters(), 1e-3, weight_decay=1e-4)
        s1 = torch.optim.lr_scheduler.OneCycleLR(o1, 2e-3, total_steps=a.synth_epochs * ((len(SX) + 63) // 64), pct_start=0.1)
        for e in range(a.synth_epochs):
            idx = rng.permutation(len(SX)); L = 0.0
            for bi in range(0, len(idx), 64):
                b = idx[bi:bi + 64]
                lp = net(to_tensor([augment(SX[k], rng) for k in b])).log_softmax(-1).permute(1, 0, 2)
                tg = [tg_of(str(SY[k])) for k in b]
                loss = ctc(lp, torch.cat(tg), torch.full((len(b),), lp.shape[0], dtype=torch.long), torch.tensor([len(t) for t in tg]))
                o1.zero_grad(); loss.backward(); o1.step(); s1.step(); L += loss.item()
            hist.append({"phase": "synth", "epoch": e, "loss": round(L / ((len(idx) + 63) // 64), 3), "test_top1": evaluate(),
                         "sec": round(time.time() - t0)})
            print(hist[-1], flush=True)
        torch.save(net.state_dict(), out / "model_synth.pt")
    weak_lr = 2e-3 if not ("SX" in z.files and a.synth_epochs) else a.weak_lr   # warm-started: gentle fine-tune
    opt = torch.optim.AdamW(net.parameters(), weak_lr / 2, weight_decay=1e-4)
    steps = a.epochs * ((len(tr) + a.bs - 1) // a.bs)
    sched = torch.optim.lr_scheduler.OneCycleLR(opt, weak_lr, total_steps=steps, pct_start=0.1)
    for e in range(a.epochs):
        idx = rng.permutation(tr); L = 0.0; nb = 0
        for bi in range(0, len(idx), a.bs):
            b = idx[bi:bi + a.bs]
            lp = net(to_tensor([augment(X[k], rng) for k in b])).log_softmax(-1).permute(1, 0, 2)
            o, ll = ll_of(lp, [cand[k] for k in b])
            mx = torch.full((len(b),), -1e30).scatter_reduce(0, o, ll, reduce="amax")
            se = torch.zeros(len(b)).index_add(0, o, torch.exp(ll - mx[o]))
            loss = -(mx.detach() + torch.log(se) + (mx - mx.detach())).mean()
            opt.zero_grad(); loss.backward(); nn.utils.clip_grad_norm_(net.parameters(), 5.0); opt.step(); sched.step()
            L += loss.item(); nb += 1
            if nb % 200 == 0:
                print(f"  ep {e} batch {nb} loss {L / nb:.3f} {round(time.time() - t0)}s", flush=True)
        hist.append({"epoch": e, "loss": round(L / max(nb, 1), 3), "test_top1": evaluate(), "sec": round(time.time() - t0)})
        print(hist[-1], flush=True)
        torch.save(net.state_dict(), out / "model.pt")
        json.dump({"seed": a.seed, "epochs": a.epochs, "train_crops": int(len(tr)), "test_crops": int(len(te)), "history": hist},
                  open(out / "report.json", "w"), indent=1)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
