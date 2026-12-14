"""FORM LAYOUT EMBEDDINGS (fleet: scripts/pfra/embed_worker.py is a verbatim copy, workflow pfra_embed_pages.yml): each
page's RULING view (adaptive binarisation, rule fragments kept by short openings, everything else dropped) embedded with
DINOv2-base (self-supervised, open source), patch features pooled over a 4 x 4 grid (layout is spatial).
12-14, the gold set (20 pre-1978 defensive pages labelled by eye, 22 same-form pairs / 168 different): this embedding
alone found 11 / 22 same-form pairs at 0 wrong joins (DiT 1, raw-page DINOv2 7, ruling-image NCC 7); with placed
heading words (both OCR engines) it is the template-discovery rule: words >= 0.4 AND embedding similarity above the
median of different-form pairs found 19 / 22 with 3 wrong joins (words alone 22 / 14).
Input: shard_NN.tar (<key>.pdf + pages.json). Output: <shard>_embed.parquet (key, emb float16[12288]).

    python embed_worker.py --pages shard_00.tar --out out/ [--threads N]
"""
import argparse
import json
import os
import tarfile
import time
from pathlib import Path

import cv2
import numpy as np
import pandas as pd

ROT = {90: cv2.ROTATE_90_CLOCKWISE, 180: cv2.ROTATE_180, 270: cv2.ROTATE_90_COUNTERCLOCKWISE}
MODEL = "facebook/dinov2-base"
H_IN, W_IN = 448, 336


def ruling_view(pdf: bytes, rot: int = 0):
    import fitz
    pg = fitz.open(stream=pdf, filetype="pdf")[0]
    pix = pg.get_pixmap(matrix=fitz.Matrix(100 / 72, 100 / 72), colorspace=fitz.csGRAY)
    g = np.frombuffer(pix.samples, np.uint8).reshape(pix.height, pix.width)
    g = cv2.rotate(g, ROT[rot]) if rot else g.copy()
    g = cv2.resize(g, (850, 1100))
    bw = cv2.adaptiveThreshold(g, 255, cv2.ADAPTIVE_THRESH_MEAN_C, cv2.THRESH_BINARY, 25, 12)
    inv = ((255 - bw) // 255).astype(np.uint8)
    v = cv2.morphologyEx(inv, cv2.MORPH_OPEN, np.ones((25, 1), np.uint8))
    h = cv2.morphologyEx(inv, cv2.MORPH_OPEN, np.ones((1, 40), np.uint8))
    return 255 - ((v | h) * 255).astype(np.uint8)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pages", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--threads", type=int, default=os.cpu_count() or 1)
    a = ap.parse_args()
    import torch
    from transformers import AutoImageProcessor, AutoModel
    torch.set_num_threads(a.threads)
    proc = AutoImageProcessor.from_pretrained(MODEL); model = AutoModel.from_pretrained(MODEL).eval()
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    stem = Path(a.pages).stem
    rows, t0 = [], time.time()
    with tarfile.open(a.pages) as tf:
        meta = json.load(tf.extractfile("pages.json"))
        members = [m for m in tf.getmembers() if m.name.endswith(".pdf")]
        for i, m in enumerate(members):
            key = m.name[:-4]
            try:
                im = ruling_view(tf.extractfile(m).read(), int((meta.get(key) or {}).get("rot", 0) or 0))
                x = proc(images=cv2.cvtColor(im, cv2.COLOR_GRAY2RGB), return_tensors="pt", do_center_crop=False,
                         size={"height": H_IN, "width": W_IN})
                with torch.no_grad():
                    p = model(**x).last_hidden_state[0, 1:]
                gh, gw = H_IN // 14, W_IN // 14
                grid = torch.nn.functional.adaptive_avg_pool2d(p[: gh * gw].reshape(gh, gw, -1).permute(2, 0, 1), (4, 4)).flatten()
                rows.append((key, (grid / grid.norm()).numpy().astype(np.float16).tolist(), None))
            except Exception as e:    # a bad page never stops the shard
                rows.append((key, None, repr(e)[:300]))
            if (i + 1) % 20 == 0:
                print(f"  {i + 1}/{len(members)} pages {time.time() - t0:.0f}s", flush=True)
    pd.DataFrame(rows, columns=["key", "emb", "error"]).to_parquet(out / f"{stem}_embed.parquet", index=False)
    print(f"{stem}: pages {len(rows)} errors {sum(r[2] is not None for r in rows)} in {time.time() - t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
