"""PFRA typed play-by-play: teach docTR's word reader (parseq) the typing of the PFRA sheets (pfra_pbp_train.yml).

Bundle = rec_words.parquet (key, game, season, why, read, text, png, held). `why` says how the label was settled (see
scripts/pfra_extract/pbp_rec_labels.py in the consumer): two readers agreeing, a word the sheets use, or the 1978+ reference
play of the same line. Pages of `held` games are never trained on; the exam is exact words on them, by `why`, before and after.
Pictures go through the reader's own preparation, so what is learned is what the page worker sees.
    python scripts/pfra/pbp_rec_train.py --bundle rec_words.parquet --lr 1e-4 --epochs 3 --minutes 240 --out out
Output: parseq_pfra.pt (state dict of the best exam), exam.json, exam_words.parquet
"""
from __future__ import annotations

import argparse
import json
import random
import time
from pathlib import Path

import cv2
import numpy as np
import pandas as pd
import torch


def picture(png: bytes) -> np.ndarray:
    return cv2.cvtColor(cv2.imdecode(np.frombuffer(png, np.uint8), cv2.IMREAD_GRAYSCALE), cv2.COLOR_GRAY2RGB)


def worn(im: np.ndarray, rng: random.Random) -> np.ndarray:
    """a slightly different copy of the picture: shifted edges, faint or heavy ink, blur, specks"""
    h, w = im.shape[:2]; a = im
    if rng.random() < .5:
        t, b, l, r = (rng.randint(-2, 2) for _ in range(4))
        a = cv2.copyMakeBorder(a, max(0, t), max(0, b), max(0, l), max(0, r), cv2.BORDER_REPLICATE)
        a = a[max(0, -t): a.shape[0] - max(0, -b), max(0, -l): a.shape[1] - max(0, -r)]
    if rng.random() < .3:
        m = cv2.getRotationMatrix2D((w / 2, h / 2), rng.uniform(-1.5, 1.5), 1); a = cv2.warpAffine(a, m, (a.shape[1], a.shape[0]), borderMode=cv2.BORDER_REPLICATE)
    f = a.astype(np.float32)
    if rng.random() < .5:
        f = 255 - (255 - f) * rng.uniform(.6, 1.35)
    if rng.random() < .3:
        f = cv2.GaussianBlur(f, (0, 0), rng.uniform(.4, 1.1))
    if rng.random() < .3:
        f += np.random.default_rng(rng.getrandbits(32)).normal(0, rng.uniform(3, 14), f.shape)
    return np.clip(f, 0, 255).astype(np.uint8)


def exam(P, pics: list, rows: pd.DataFrame) -> dict:
    P.model.eval(); got = []
    with torch.inference_mode():
        for i in range(0, len(pics), 256):
            got += [t for t, _ in P(pics[i:i + 256])]
    r = rows.assign(got=got); r["ok"] = r.got == r.text
    print({w: (round(100 * float(g.ok.mean()), 1), len(g)) for w, g in r.groupby("why")}, "digits", round(100 * float(r[r.text.str.contains(r"\d")].ok.mean()), 1), flush=True)
    return r


def main() -> int:
    ap = argparse.ArgumentParser(); ap.add_argument("--bundle", required=True); ap.add_argument("--out", required=True); ap.add_argument("--lr", type=float, default=1e-4)
    ap.add_argument("--epochs", type=int, default=3); ap.add_argument("--minutes", type=float, default=240); ap.add_argument("--bs", type=int, default=64); ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--start", default="", help="weights of an earlier round (parseq_pfra.pt) to go on from"); ap.add_argument("--exam", type=int, default=0, help="words in the exam (0 = all)")
    ap.add_argument("--cut", type=int, default=0, help="1 = the strips end after the widest word of their batch (pbp_strips.cut)"); ap.add_argument("--keep", default="", help="layers of the picture half that stay, e.g. 0,1,3,4,6,7,9,11")
    a = ap.parse_args(); out = Path(a.out); out.mkdir(parents=True, exist_ok=True); rng = random.Random(7); torch.manual_seed(7); t0 = time.time()
    import pbp_strips as S
    from doctr.models import recognition_predictor
    P = recognition_predictor("parseq", pretrained=True); M = P.model; vocab = set(M.vocab)
    if a.start:
        S.load(M, torch.load(a.start, map_location="cpu", weights_only=True)); print("goes on from", a.start, flush=True)
    d = pd.read_parquet(a.bundle); d = d[d.text.map(lambda t: 0 < len(t) <= 30 and set(t) <= vocab)].reset_index(drop=True); pics = [picture(b) for b in d.png]
    fit = np.array([p.shape[1] / p.shape[0] < 8 for p in pics]); tr = np.flatnonzero(~d.held.values & fit); ho = np.flatnonzero(d.held.values & fit)
    if a.exam and len(ho) > a.exam:
        ho = np.sort(np.random.default_rng(5).choice(ho, a.exam, replace=False))
    if a.limit:
        tr, ho = tr[: a.limit], ho[: a.limit]
    print(len(tr), "to learn from,", len(ho), "held out", d.why[tr].value_counts().to_dict(), "threads", torch.get_num_threads(), flush=True)
    hp, hr = [pics[i] for i in ho], d.loc[ho, ["key", "game", "season", "why", "read", "text"]]
    score = lambda r: float(np.mean([g.ok.mean() for _, g in r.groupby("why") if len(g) >= 20] or [0]))  # noqa: E731
    r0 = exam(P, hp, hr); best, log = score(r0), [dict(step=0, score=score(r0))]; hr["before"] = r0.got; shape = [p.shape[1] / p.shape[0] for p in pics]
    if a.cut or a.keep:                                    # another reader: whatever it learns is kept, the start's exam stands beside it
        by = sorted(range(len(hp)), key=lambda i: hp[i].shape[1] / hp[i].shape[0]); hp = [hp[i] for i in by]; hr = hr.iloc[by]; P.pre_processor.batch_size = 32; best = -1.0
        M = S.slim(M, [int(x) for x in a.keep.split(",")]) if a.keep else M; M = S.cut(M) if a.cut else M
        r = exam(P, hp, hr[["key", "game", "season", "why", "read", "text"]]); print("changed, not taught yet", round(100 * score(r), 2), flush=True)
    hard = d.why.isin(["word", "name", "gain", "opening"]).values & (not a.start); order0 = [i for i in tr for _ in range(2 if hard[i] else 1)]
    steps = a.epochs * (len(order0) // a.bs); opt = torch.optim.AdamW(M.parameters(), lr=a.lr, weight_decay=1e-4)
    sch = torch.optim.lr_scheduler.OneCycleLR(opt, a.lr, total_steps=max(2, steps), pct_start=.1); n, run, stop = 0, [], False
    for ep in range(a.epochs):
        rng.shuffle(order0)
        for idx in S.like_shapes(order0, shape, a.bs, rng) if a.cut else [order0[k:k + a.bs] for k in range(0, len(order0) - a.bs + 1, a.bs)]:
            M.train(); x = P.pre_processor([worn(pics[i], rng) for i in idx]); x = torch.cat(list(x))
            y = [d.text[i] for i in idx]
            loss = M(x, target=y)["loss"]; opt.zero_grad(); loss.backward(); torch.nn.utils.clip_grad_norm_(M.parameters(), 5); opt.step(); sch.step(); n += 1; run.append(float(loss))
            if n % 25 == 0:
                print(f"step {n}/{steps} loss {np.mean(run[-25:]):.3f} {(time.time() - t0) / 60:.0f} min", flush=True)
            stop = time.time() - t0 > a.minutes * 60
            if stop or n % max(50, steps // (a.epochs * 2)) == 0 or n == steps:
                r = exam(P, hp, hr[["key", "game", "season", "why", "read", "text"]]); s = score(r); log.append(dict(step=n, score=s)); print("exam", n, round(100 * s, 2), "best so far", round(100 * best, 2), flush=True)
                if s > best:
                    best = s; hr["after"] = r.got.values; torch.save({q: v.half() if v.is_floating_point() else v for q, v in M.state_dict().items()}, out / "parseq_pfra.pt")
                json.dump(dict(log=log, lr=a.lr, cut=a.cut, keep=a.keep, learned=len(tr), held=len(ho)), open(out / "exam.json", "w"))
            if stop:
                break
        if stop:
            break
    hr.to_parquet(out / "exam_words.parquet", index=False); print("best", round(100 * best, 2), "minutes", round((time.time() - t0) / 60))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
