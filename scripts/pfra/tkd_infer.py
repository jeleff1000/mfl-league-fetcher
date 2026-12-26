"""PFRA TKD/YDS boxes read by halves from STORED crops (12-24, F44 on production without a page re-read).

The sack box (times tackled attempting to pass / yards lost) is one printed cell split by a diagonal; production read it
whole (Joe's keyed sack boxes: 7.7% right whole, 67.8% by halves). This job reads the stored crops of production's sack
boxes by halves (grid_worker.tkd_halves + the given main reader) -> 'a/b' where both halves read a number.
Inputs: crops_<s>.npz (imgs N x 48 x 160, keys, ix), the reader (crnn_ed0.pt). Output: tkd_halves.parquet
(key, ix, ab, ca, cb) - folded by the tracker into grid_ed0/work/tkd_halves.parquet, applied by land_grid like Joe's keys.
    python scripts/pfra/tkd_infer.py --crops crops_0.npz --model crnn_ed0.pt --out out
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import torch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import grid_worker as G  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--crops", required=True); ap.add_argument("--model", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--threads", type=int, default=4)
    a = ap.parse_args()
    torch.set_num_threads(a.threads)
    z = np.load(a.crops, allow_pickle=False)
    imgs, keys, ixs = z["imgs"], z["keys"], z["ix"]
    net = G.CRNN(); net.load_state_dict(torch.load(a.model, map_location="cpu")); net.eval()
    halves = [G.tkd_halves(im) for im in imgs]
    idx = [i for i, h in enumerate(halves) if h[0] is not None and h[1] is not None]
    pa, ca = G.read(net, [halves[i][0] for i in idx]) if idx else ([], [])
    pb, cb = G.read(net, [halves[i][1] for i in idx]) if idx else ([], [])
    rows = []
    for j, i in enumerate(idx):
        ab = f"{pa[j]}/{pb[j]}" if re.fullmatch(r"\d+", pa[j] or "") and re.fullmatch(r"-?\d+", pb[j] or "") else ""
        rows.append(dict(key=str(keys[i]), ix=int(ixs[i]), ab=ab, ca=float(ca[j]), cb=float(cb[j])))
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows, columns=["key", "ix", "ab", "ca", "cb"]).to_parquet(out / "tkd_halves.parquet", index=False)
    print("boxes", len(imgs), "| both halves inked", len(idx), "| read a/b", sum(1 for r in rows if r["ab"]), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
