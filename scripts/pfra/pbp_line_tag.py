"""PFRA typed play-by-play: the trained line reader over stored page lines (pfra_pbp_line_tag.yml).

In: lines.parquet (doc, page, line, text; `doc` = any name for one reading of one set of pages), model folder of pbp_line_train.py (config.json, reader.pt, tokenizer).
Out: tags.parquet (doc, page, line, tags, kinds): float16 bytes, words x len(TAGS) and len(KINDS). A line is read with the lines before and behind it on its page.
    python scripts/pfra/pbp_line_tag.py --lines lines.parquet --model model --part 0 --of 4 --out out
"""
from __future__ import annotations

import argparse
import time
import zlib
from pathlib import Path

import numpy as np
import pandas as pd
import torch
from transformers import AutoConfig, AutoTokenizer

import pbp_line_train as T


def load(folder: str):
    tok = AutoTokenizer.from_pretrained(folder); tok.do_lower_case_ = tok.tokenize("Smith")[0] == "smith"
    net = T.Reader(folder, AutoConfig.from_pretrained(folder)); net.load_state_dict(torch.load(Path(folder) / "reader.pt", map_location="cpu", weights_only=True)); net.eval()
    return tok, net


def tag(tok, net, L: list[tuple[str, str, str]], bs: int = 128):
    """[(line before, line, line behind)] -> [(words x tags, kinds)]"""
    E = [(len(ws := x[1].split()), *T.encode(tok, x[0], ws, x[2])) for x in L]; out: list = [None] * len(L); order = sorted(range(len(L)), key=lambda i: len(E[i][1]))
    with torch.inference_mode():
        for a in range(0, len(order), bs):
            p = order[a:a + bs]; n = max(len(E[i][1]) for i in p); ids = torch.full((len(p), n), tok.pad_token_id); mask = torch.zeros((len(p), n), dtype=torch.long)
            for b, i in enumerate(p):
                ids[b, :len(E[i][1])] = torch.tensor(E[i][1]); mask[b, :len(E[i][1])] = 1
            q, k = net(ids, mask); q, k = q.softmax(-1).numpy(), k.softmax(-1).numpy()
            for b, i in enumerate(p):
                z = np.zeros((E[i][0], q.shape[2]), np.float16); z[:, 0] = 1
                for j, c in enumerate(E[i][2]):
                    if c >= 0:
                        z[j] = q[b, c]
                out[i] = (z, k[b].astype(np.float16))
    return out


def main() -> int:
    ap = argparse.ArgumentParser(); ap.add_argument("--lines", required=True); ap.add_argument("--model", required=True); ap.add_argument("--out", required=True); ap.add_argument("--part", type=int, default=0); ap.add_argument("--of", type=int, default=1); a = ap.parse_args()
    t0 = time.time(); d = pd.read_parquet(a.lines); d = d[d.doc.map(lambda x: zlib.crc32(x.encode()) % a.of == a.part)].sort_values(["doc", "page", "line"]); g = d.groupby(["doc", "page"], sort=False).text
    L = list(zip(g.shift(1).fillna(""), d.text, g.shift(-1).fillna(""))); print(len(L), "lines", flush=True); tok, net = load(a.model); got = []
    for i in range(0, len(L), 8192):
        got += tag(tok, net, L[i:i + 8192]); print(len(got), round(time.time() - t0), "s", flush=True)
    Path(a.out).mkdir(parents=True, exist_ok=True)
    d.assign(tags=[z.tobytes() for z, _ in got], kinds=[k.tobytes() for _, k in got]).drop(columns="text").to_parquet(Path(a.out) / f"tags_{a.part}.parquet", index=False)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
