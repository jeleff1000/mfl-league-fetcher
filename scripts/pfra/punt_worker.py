"""PFRA handwritten NFL Final Individual Statistics form, PUNTING block only (pfra_punt_pages.yml): the per-page fleet
worker for pages the grid reader already read.

Per page: render the single-page PDF and register its two panels with grid_worker.py (the same port the grid worker
runs), then read the block with punt_block.read_page - a verbatim copy of the private repo's fis_grid/punt_block.py,
the one copy of the block's geometry and read, which punt_read.py runs locally:
    punt/<key>.parquet    the block's rows in the pred schema (occ16 page side cc edition ed_margin sec row col ink p pconf)
    punt/<key>.npz        its crops (imgs, in row order)
    punt_status.parquet   key, status for every page reached: ok | no_punting_edition | error ...
    report.json
Everything that needs the page's pred (has_punting / no_panels / crop alignment, the append, the done list) is the
private fold, fis_grid/punt_fleet.py ingest - so the worker never needs the pred files.

Inputs: --pages <shard>.tar (<occ16>pNNN.pdf + pages.json: key -> {rot, ...}), as grid_bundle.py pages writes it
        --models <dir>: the grid models tar (crnn_ed0.pt, ref.png, ref_c.png, tpl_rows_{a,b,c}.json, tpl_full_{a,b,c}.npy)
    python scripts/pfra/punt_worker.py --pages shard_00.tar --models models --out out [--workers N]
"""
from __future__ import annotations

import argparse
import json
import os
import tarfile
import time
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import torch

import grid_worker as GW
import punt_block as PB

FORM = NET = KIT = TF = META = None


def _init(models: str, pages: str):
    """one per process: the form references, the digit model, the shard (one thread each, as punt_read.py locally)"""
    global FORM, NET, KIT, TF, META
    torch.set_num_threads(1)
    md = Path(models)
    FORM = GW.Form(md)
    NET = GW.CRNN(); NET.load_state_dict(torch.load(md / "crnn_ed0.pt", map_location="cpu")); NET.eval()
    KIT = SimpleNamespace(edition=lambda w: FORM.edition(GW.linemask(w)), cells=GW.number_cells, norm_cell=GW.norm_cell,
                          to_tensor=GW.to_tensor, decode=GW.decode, CH=GW.CH, CW=GW.CW, INY=GW.INY, PADX=GW.PADX)
    TF = tarfile.open(pages)
    META = json.load(TF.extractfile("pages.json"))


def read_one(key: str):
    """-> (key, status, rows or None, crops or None); one bad page never sinks the shard"""
    try:
        g = GW.render(TF.extractfile(f"{key}.pdf").read(), int(META[key].get("rot") or 0))
        d, imgs = PB.read_page(FORM.warped_panels(g), KIT, NET, key[:16], int(key[17:]))
        if d is None:
            return key, imgs, None, None
        return key, "ok", d, np.stack(imgs)
    except Exception as e:  # noqa: BLE001 - the status says why; the fold records it like a local failure
        return key, f"error {e!r}"[:120], None, None


def _write_status(out: Path, st: list):
    tmp = out / "punt_status.parquet.tmp"
    pd.DataFrame(st, columns=["key", "status"]).to_parquet(tmp, index=False)
    os.replace(tmp, out / "punt_status.parquet")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pages", required=True); ap.add_argument("--models", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--workers", type=int, default=1, help="processes (one torch thread each); 1 = in this process")
    ap.add_argument("--limit", type=int, default=0)
    a = ap.parse_args()
    out = Path(a.out); (out / "punt").mkdir(parents=True, exist_ok=True)
    with tarfile.open(a.pages) as tf:
        keys = sorted(json.load(tf.extractfile("pages.json")))[: a.limit or None]
    st, tally, t0 = [], {}, time.time()
    if a.workers > 1:
        from multiprocessing import Pool
        pool = Pool(a.workers, initializer=_init, initargs=(a.models, a.pages))
        results = pool.imap_unordered(read_one, keys)
    else:
        pool = None
        _init(a.models, a.pages)
        results = map(read_one, keys)
    for n, (key, status, d, imgs) in enumerate(results, 1):
        if d is not None:      # files first, then the status row: an 'ok' in the status always has its files
            d.to_parquet(out / "punt" / f"{key}.parquet", index=False)
            np.savez_compressed(out / "punt" / f"{key}.npz", imgs=imgs)
        st.append((key, status)); k = status.split()[0]; tally[k] = tally.get(k, 0) + 1
        if k == "error":
            print("ERROR", key, status, flush=True)
        if n % 20 == 0 or n == len(keys):      # a job cut off by its timeout still uploads what it settled
            _write_status(out, st)
            print(n, len(keys), tally, f"{time.time() - t0:.0f}s", flush=True)
    if pool is not None:
        pool.close(); pool.join()
    if not st:
        _write_status(out, st)
    json.dump(dict(tally=tally, pages=len(keys), sec=round(time.time() - t0)), open(out / "report.json", "w"), indent=1)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
