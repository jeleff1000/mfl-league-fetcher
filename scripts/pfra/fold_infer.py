"""PFRA handwritten-form grid: two held-out reads per cell (fleet job, pfra_fold_infer.yml).

For each page in the shard, the partition-a and partition-b fold models that never trained on the page's game
(game -> fold = sha256('<partition>|<game>') % 5, exactly fold_train.py's rule) read every cell crop.
Inputs: cells_<s>.tar (<occ16>pNNN.npz, imgs N x 48 x 160), fold_models.tar (pfra-fold-<p><k>.pt), games.json.
Output: <out>/<occ16>pNNN.parquet with idx, pa, pb, model_a, model_b (same schema as the private fold_reads.py);
when the models tar also holds pfra-fold-all0.pt (the production reader), p and pconf too (12-12: retrained reader rollout).

    python scripts/pfra/fold_infer.py --cells cells_0.tar --models fold_models.tar --games games.json --out out
"""
from __future__ import annotations

import argparse
import io
import json
import tarfile
from pathlib import Path

import numpy as np
import pandas as pd
import torch

from fold_train import CRNN, decode, fold_of, to_tensor


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cells", required=True); ap.add_argument("--models", required=True)
    ap.add_argument("--games", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--threads", type=int, default=4)
    a = ap.parse_args()
    torch.set_num_threads(a.threads)
    models = {}
    with tarfile.open(a.models) as t:
        for m in t.getmembers():
            n = CRNN(); n.load_state_dict(torch.load(io.BytesIO(t.extractfile(m).read()), map_location="cpu")); n.eval()
            models[m.name.replace("pfra-fold-", "").replace(".pt", "")] = n
    assert sum(1 for k in models if k[0] in "ab" and k[1:].isdigit()) == 10, sorted(models)
    main_model = models.get("all0")        # optional: the production reader re-reads every cell too (column p, pconf)
    games = json.load(open(a.games))
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    n = 0
    with tarfile.open(a.cells) as t:
        for m in t.getmembers():
            key = m.name[:-4]
            imgs = np.load(io.BytesIO(t.extractfile(m).read()))["imgs"]
            g = games[key]
            ma, mb = f"a{fold_of('a', g)}", f"b{fold_of('b', g)}"
            res = {}
            with torch.no_grad():
                for tag, mk in (("pa", ma), ("pb", mb)) + ((("p", "all0"),) if main_model is not None else ()):
                    P, C = [], []
                    for i in range(0, len(imgs), 512):
                        lp = models[mk](to_tensor(list(imgs[i:i + 512]))).log_softmax(-1)
                        P += decode(lp)
                        if tag == "p":
                            C += lp.exp().max(-1).values.min(1).values.tolist()
                    res[tag] = P
                    if tag == "p":
                        res["pconf"] = C
            row = {"idx": np.arange(len(imgs)), "pa": res["pa"], "pb": res["pb"], "model_a": ma, "model_b": mb}
            if main_model is not None:
                row.update(p=res["p"], pconf=res["pconf"], model_main="all0")
            pd.DataFrame(row).to_parquet(out / f"{key}.parquet", index=False)
            n += 1
            if n % 10 == 0:
                print(n, flush=True)
    print("pages", n)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
