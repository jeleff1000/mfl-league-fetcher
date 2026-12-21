"""Fine-tune the team digit CRNN on the FIS label reading's ARITHMETIC-CONFIRMED crops - on Actions (12-19, Joe: bulk
work belongs on the fleet). fleet copy: scripts/pfra/digit_train.py (verbatim); workflow pfra_digit_train.yml.

Inputs (a released bundle, sha256-verified by the workflow):
  crops.npz   imgs (N, 48, 160) uint8, labels (N,) str, hard (N,) bool, keys (N,) str - the f3 worker's fis_crops.npz
              of every shard, concatenated (cells of columns the page's own arithmetic proves + proven longs; HARD = the
              reading differed and the arithmetic repaired it)
  fis.npz     imgs, labels: the FIS grid training cells the current model keeps reading (joined.parquet, train_team's
              filter) - mixed in so the model does not forget the grid forms
  init.pt     the current model (crnn_team_r1.pt)
Split BY PAGE (20% held out; or bundle.json's test_keys when the bundle names them). Reports exact match before / after on the held-out crops, their hard cells, and held-out
FIS cells; saves the best epoch whose FIS accuracy did not fall by more than 0.5 point. No outside source decides a label.

    python digit_train.py --bundle <dir> --epochs 8 --threads 4 --out out
"""
import argparse
import json
import time
from pathlib import Path

import numpy as np
import torch
import torch.nn as nn

from crnn import C2I, CRNN, VOC, augment, decode, to_tensor


def acc(net, X, Y):
    if not len(X):
        return None
    net.eval(); P = []
    with torch.no_grad():
        for i in range(0, len(X), 512):
            P += decode(net(to_tensor(X[i:i + 512])).log_softmax(-1))
    net.train()
    return round(float((np.array(P) == np.array(Y)).mean()), 4)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bundle", required=True); ap.add_argument("--epochs", type=int, default=8)
    ap.add_argument("--threads", type=int, default=4); ap.add_argument("--easy", type=int, default=120000)
    ap.add_argument("--fis", type=int, default=12000); ap.add_argument("--out", required=True)
    ap.add_argument("--fis-gate", type=float, default=0.005,
                    help="max drop on the grid-reader FIS cells an epoch may have to be saved; < 0 = off (12-19: a model "
                         "used ONLY by the label reader - other crop pipeline - is judged on the label crops alone)")
    a = ap.parse_args()
    torch.set_num_threads(a.threads)
    rng = np.random.default_rng(0)
    b = Path(a.bundle); out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    z = np.load(b / "crops.npz")
    X, Y, H, Kp = z["imgs"], z["labels"].astype(str), z["hard"].astype(bool), z["keys"].astype(str)
    ok = np.array([len(y) > 0 and all(c in VOC for c in y) for y in Y])
    X, Y, H, Kp = X[ok], Y[ok], H[ok], Kp[ok]
    pages = np.unique(Kp); rng.shuffle(pages); test = set(pages[: max(1, len(pages) // 5)])
    info = json.load(open(b / "bundle.json")) if (b / "bundle.json").exists() else {}
    if info.get("test_keys"):       # F10 (12-21): a fixed held-out set - pages the start model never trained on
        test = set(info["test_keys"])
    te = np.array([k in test for k in Kp])
    tr_hard = np.where(~te & H)[0]; tr_easy = np.where(~te & ~H)[0]
    rng.shuffle(tr_easy); tr = np.concatenate([tr_hard, tr_easy[: a.easy]])
    f = np.load(b / "fis.npz")
    Fi, Fl = f["imgs"], f["labels"].astype(str)
    fi = rng.permutation(len(Fi)); n_tr = min(a.fis, int(len(Fi) * 0.8))     # always a held-out FIS set (forgetting check)
    ftr, fte = fi[:n_tr], fi[n_tr:n_tr + 3000]
    Xtr = list(X[tr]) + list(Fi[ftr]); Ytr = list(Y[tr]) + list(Fl[ftr])
    Xte, Yte = list(X[te]), list(Y[te]); Hte = np.where(H[te])[0]
    Xh, Yh = [Xte[i] for i in Hte], [Yte[i] for i in Hte]
    Xf, Yf = list(Fi[fte]), list(Fl[fte])
    print(f"crops {len(X)} (hard {int(H.sum())}) pages {len(pages)} | train {len(Xtr)} (hard {len(tr_hard)}, fis {len(ftr)}) | "
          f"held-out {len(Xte)} (hard {len(Xh)}, pages {len(test)}) | fis held-out {len(Xf)}", flush=True)
    net = CRNN(); net.load_state_dict(torch.load(b / "init.pt", map_location="cpu")); net.train()
    base = dict(held_out=acc(net, Xte, Yte), hard=acc(net, Xh, Yh), fis=acc(net, Xf, Yf))
    print("start", base, flush=True)
    BS = 64
    opt = torch.optim.AdamW(net.parameters(), 3e-4, weight_decay=1e-4); ctc = nn.CTCLoss(zero_infinity=True)
    sched = torch.optim.lr_scheduler.OneCycleLR(opt, 3e-4, total_steps=a.epochs * ((len(Xtr) + BS - 1) // BS), pct_start=0.15)
    best, hist, t0 = base["held_out"] or 0, [], time.time()
    for ep in range(a.epochs):
        idx = rng.permutation(len(Xtr)); L = 0.0
        for i in range(0, len(idx), BS):
            bi = idx[i:i + BS]
            x = to_tensor([augment(Xtr[k], rng) for k in bi])
            tg = [torch.tensor([C2I[c] for c in Ytr[k]], dtype=torch.long) for k in bi]
            lp = net(x).log_softmax(-1).permute(1, 0, 2); tl = torch.tensor([len(t) for t in tg])
            loss = ctc(lp, torch.cat(tg), torch.full((len(bi),), lp.shape[0], dtype=torch.long), tl)
            opt.zero_grad(); loss.backward(); opt.step(); sched.step(); L += loss.item()
        r = dict(epoch=ep, loss=round(L, 1), held_out=acc(net, Xte, Yte), hard=acc(net, Xh, Yh), fis=acc(net, Xf, Yf),
                 secs=round(time.time() - t0))
        hist.append(r); print(r, flush=True)
        if r["held_out"] >= best and (a.fis_gate < 0 or base["fis"] is None or r["fis"] >= base["fis"] - a.fis_gate):
            best = r["held_out"]; torch.save(net.state_dict(), out / "crnn_team_r2.pt"); print("saved", flush=True)
    json.dump(dict(start=base, epochs=hist, best_held_out=best, saved=(out / "crnn_team_r2.pt").exists()),
              open(out / "metrics.json", "w"), indent=1)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
