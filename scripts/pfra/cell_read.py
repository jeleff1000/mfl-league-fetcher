"""CELL READER (fleet: scripts/pfra/cell_read.py is a verbatim copy, workflow pfra_cell_reads.yml): a third, independent
read of single printed values, each from its own crop - typed_cells.read3 (the second OCR engine's recogniser at two
scales + the digit CRNN at three paddings; the literal at least two of the three print) with the crops cut beforehand.

12-26: on typed 1991-99 stat pages most doubtful values are right and only lack a second read (the other OCR passes did
not parse that table). Pilot, 24 pages, judged by the supertable: landed control 148 / 148 right; 'column total holds, no
second read' where this read agrees 139 / 139; where it differs from a value whose total fails 6 of 7 right, ours 0 of 7.
No training was needed: engine, model and method are the ones built for typed defensive sheets (12-14).
Nothing here decides a value: the landing side compares the read with the page's own reads and totals.

  in   shard_NN.parquet (cell_bundle.py): id, png (grey crop of the word box + margin)
  out  cells_NN.parquet: id, r1, r2 (second engine, two scales), a (digit model), r3 (majority | '?' | null = no ink)

    python cell_read.py --shard shard_00.parquet --model crnn_team_r1.pt --out out/ [--threads N]
"""
import slot_read as SR  # first: it loads the OCR engine before cv2 / torch (Windows)

import argparse  # noqa: E402
import re  # noqa: E402
import time  # noqa: E402
from collections import Counter  # noqa: E402
from concurrent.futures import ProcessPoolExecutor  # noqa: E402
from pathlib import Path  # noqa: E402

import cv2  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import torch  # noqa: E402


def digits(v) -> str:
    return re.sub(r"[^0-9.\-]", "", v or "")


def reads(c):
    """-> (r1, r2, a, r3) of one grey crop"""
    t = SR.trim(c, vpad=0.0, hpad=0.0)
    if t is None:
        return None, None, None, None
    tb = cv2.copyMakeBorder(t, 12, 12, 12, 12, cv2.BORDER_CONSTANT, value=255)
    r1 = digits(SR.rec(tb))
    r2 = digits(SR.rec(cv2.resize(tb, None, fx=2, fy=2, interpolation=cv2.INTER_CUBIC)))
    st = SR.stretch(c)
    ims = [SR.trim(st, vpad=v, hpad=v * 0.67) for v in SR.VPADS]
    a = None
    if all(i is not None for i in ims):
        with torch.no_grad():
            lits = [x.strip("-") for x in SR.decode(SR._NET(SR.to_tensor([SR.norm_img(i) for i in ims])).log_softmax(-1))]
        v, n = Counter(lits).most_common(1)[0]
        a = v if n >= 2 else None
    votes = Counter(x for x in (r1, r2, a) if x)
    v, n = votes.most_common(1)[0] if votes else ("?", 2)
    return r1, r2, a, (v if n >= 2 else "?")


def _init(model):
    torch.set_num_threads(1); cv2.setNumThreads(1)
    SR._init(model, {})


def _chunk(rows):
    out = []
    for i, png in rows:
        try:
            out.append((i, *reads(cv2.imdecode(np.frombuffer(png, np.uint8), cv2.IMREAD_GRAYSCALE)), None))
        except Exception as e:  # noqa: BLE001 - one bad crop never costs the shard; it is reported
            out.append((i, None, None, None, "?", repr(e)[:120]))
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--shard", required=True); ap.add_argument("--model", required=True)
    ap.add_argument("--out", required=True); ap.add_argument("--threads", type=int, default=4)
    a = ap.parse_args()
    d = pd.read_parquet(a.shard); rows = list(zip(d.id, d.png)); t = time.time(); got = []
    with ProcessPoolExecutor(a.threads, initializer=_init, initargs=(a.model,)) as ex:
        for part in ex.map(_chunk, [rows[i:i + 200] for i in range(0, len(rows), 200)]):
            got += part
            if len(got) % 2000 < 200:
                print(len(got), "of", len(rows), round(time.time() - t), "s", flush=True)
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    r = pd.DataFrame(got, columns=["id", "r1", "r2", "a", "r3", "error"])
    assert len(r) == len(d), "a crop without a result"
    r.to_parquet(out / Path(a.shard).name.replace("shard_", "cells_"), index=False)
    print("cells", len(r), "unread", int((r.r3 == "?").sum()), "no ink", int(r.r3.isna().sum()), "errors", int(r.error.notna().sum()))
    return 0 if r.error.notna().mean() < 0.01 else 1


if __name__ == "__main__":
    raise SystemExit(main())
