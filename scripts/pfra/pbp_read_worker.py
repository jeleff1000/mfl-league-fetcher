"""PFRA typed play-by-play: read the SAME scanned pages with several engines and image clean-ups (pfra_pbp_read.yml).
The pages are legible typing; Tesseract alone garbles the pre-1990 ones. This worker only READS; scoring (typed answer key,
player totals of the same game) happens with the consumer. A 'spec' is <engine>:<clean-up>.

engines   tess     Tesseract, one uniform block            v4      PP-OCRv4 mobile, picture shrunk to 2,000 px (stock)
          v4big    PP-OCRv4 mobile at full 300 dpi size     v5en    PP-OCRv5 English recogniser, full size
          v5srv    PP-OCRv5 server recogniser, full size    v6      PP-OCRv6 medium recogniser, full size
          doctr   docTR db_resnet50 + parseq   doctrbig the same, words found on a larger picture (doctrvit / doctrcrnn: with
                  another recogniser; doctrpfra(s|w): parseq taught on these sheets, weights in/parseq_pfra.pt)      trocr  v5 lines + TrOCR printed
clean-ups turn     as scanned; a page that reads as nonsense is read again the other three ways up, the best is kept
          raw      as scanned      clean  straightened, background flattened, specks dropped      soft  clean + slight blur
Output: <out>/words.parquet  key, spec, line, word, x0, y0, x1, y1, text, conf     <out>/pages.parquet  key, spec, sec, error, turned
    python scripts/pfra/pbp_read_worker.py --pages shard_000.tar --spec v5en:clean --out out
Bulk: a plan (json: job -> [{tag, shard, keys}]) names pages inside bundles that are already releases; the worker fetches each bundle, reads its
pages and writes words_<n>.parquet / pages_<n>.parquet per bundle, so a job that stops keeps what it read:
    python scripts/pfra/pbp_read_worker.py --plan plan.json --job 7 --repo owner/name --procs 2 --spec doctr:raw --out out
"""
from __future__ import annotations

import argparse
import json
import tarfile
import time
from pathlib import Path

import cv2
import numpy as np
import pandas as pd

DPI = 300
ROT = {90: cv2.ROTATE_90_CLOCKWISE, 180: cv2.ROTATE_180, 270: cv2.ROTATE_90_COUNTERCLOCKWISE}


def render(pdf: bytes, rot: int) -> np.ndarray:
    import fitz
    pg = fitz.open(stream=pdf, filetype="pdf")[0]
    pix = pg.get_pixmap(matrix=fitz.Matrix(DPI / 72, DPI / 72), colorspace=fitz.csGRAY)
    a = np.frombuffer(pix.samples, np.uint8).reshape(pix.height, pix.stride)[:, :pix.width]
    return cv2.rotate(a, ROT[rot]) if rot else a.copy()


def deskew(im: np.ndarray) -> np.ndarray:
    """the angle (within 3 degrees) whose row sums are the sharpest"""
    s = cv2.resize(im, None, fx=.33, fy=.33, interpolation=cv2.INTER_AREA)
    b = (cv2.adaptiveThreshold(s, 255, cv2.ADAPTIVE_THRESH_GAUSSIAN_C, cv2.THRESH_BINARY_INV, 31, 12) > 0).astype(np.float32)
    h, w = b.shape; best = (-1.0, 0.0)
    for a in np.arange(-3, 3.01, .25):
        r = cv2.warpAffine(b, cv2.getRotationMatrix2D((w / 2, h / 2), float(a), 1), (w, h))
        p = r[:, int(w * .05):int(w * .95)].sum(1); v = float(((p[1:] - p[:-1]) ** 2).sum())
        if v > best[0]:
            best = (v, float(a))
    h, w = im.shape
    return im if abs(best[1]) < .2 else cv2.warpAffine(im, cv2.getRotationMatrix2D((w / 2, h / 2), best[1], 1), (w, h), borderValue=255, flags=cv2.INTER_CUBIC)


def clean(im: np.ndarray) -> np.ndarray:
    im = deskew(im)
    bg = cv2.medianBlur(cv2.dilate(im, np.ones((15, 15), np.uint8)), 51)
    f = cv2.divide(im, bg, scale=255); lo = float(np.percentile(f, 1.0))
    f = np.clip((f.astype(np.float32) - lo) * 255 / max(1.0, 245 - lo), 0, 255).astype(np.uint8)
    n, lab, st, _ = cv2.connectedComponentsWithStats((f < 150).astype(np.uint8), connectivity=8)
    small = st[:, 4] < 12; small[0] = False
    f[cv2.dilate(small[lab].astype(np.uint8), np.ones((3, 3), np.uint8)) > 0] = 255
    return f


CLEAN = {"raw": lambda x: x, "turn": lambda x: x, "clean": clean, "soft": lambda x: cv2.GaussianBlur(clean(x), (0, 0), 1.2)}


def group(segs: list[tuple]) -> list[list[tuple]]:
    """(x0, y0, x1, y1, text, conf) boxes -> typed lines, top to bottom, left to right"""
    L: list[list] = []
    for r in sorted(segs, key=lambda r: (r[1] + r[3]) / 2):
        cy, h = (r[1] + r[3]) / 2, r[3] - r[1]
        for ln in L[-4:]:
            if abs(ln[0] - cy) < h * .45:
                ln[1].append(r); ln[0] = sum((q[1] + q[3]) / 2 for q in ln[1]) / len(ln[1]); break
        else:
            L.append([cy, [r]])
    return [sorted(ln[1]) for ln in L]


def box(b, t, s):
    xs = [float(p[0]) for p in b]; ys = [float(p[1]) for p in b]
    return min(xs), min(ys), max(xs), max(ys), t, float(s) * 100


def by_length(rec):
    """a word reader writes letter by letter until the longest word of its batch ends: batches of words of like shape end sooner. Same words out, in the order they came in."""
    import torch
    rec.pre_processor.batch_size = 32

    class Sorted(torch.nn.Module):
        def __init__(self) -> None:
            super().__init__(); self.rec = rec

        def forward(self, crops, **kw):
            at = sorted(range(len(crops)), key=lambda i: crops[i].shape[1] / max(1, crops[i].shape[0])); got = self.rec([crops[i] for i in at], **kw); out = [None] * len(crops)
            for i, w in zip(at, got):
                out[i] = w
            return out
    return Sorted()


def reader(engine: str, threads: int = 0):
    """threads: how many cores this one reader may use (0 = the engine's own choice: onnxruntime then takes them all, and two readers side by side fight for them)"""
    if engine == "echo":                                 # tests: no engine, the page's size is its one word
        return lambda im: [[(0, 0, 1, 1, f"{im.shape[1]}x{im.shape[0]}", 99.0)]]
    bgr = lambda im: cv2.cvtColor(im, cv2.COLOR_GRAY2BGR)  # noqa: E731
    if engine == "tess":
        import pytesseract

        def rd(im):
            d = pytesseract.image_to_data(im, config="--psm 6", output_type=pytesseract.Output.DICT); L: dict = {}
            for i, t in enumerate(d["text"]):
                if t.strip():
                    x, y = d["left"][i], d["top"][i]
                    L.setdefault((d["block_num"][i], d["par_num"][i], d["line_num"][i]), []).append((x, y, x + d["width"][i], y + d["height"][i], t, float(d["conf"][i])))
            return list(L.values())
        return rd
    if engine in ("v4", "v4big"):
        from rapidocr_onnxruntime import RapidOCR
        E = RapidOCR(text_score=.05, **({"max_side_len": 4000} if engine == "v4big" else {}))
        return lambda im: group([box(*r) for r in (E(bgr(im), use_cls=False)[0] or [])])
    if engine in ("v5en", "v5srv", "v6", "trocr"):
        from rapidocr import LangRec, ModelType, OCRVersion, RapidOCR
        srv, v6 = engine == "v5srv", engine == "v6"
        E = RapidOCR(params={"Global.text_score": .05, "Global.max_side_len": 4000, "Global.use_cls": False,
                             "Det.ocr_version": OCRVersion.PPOCRV6 if v6 else OCRVersion.PPOCRV5, "Det.model_type": ModelType.SMALL if v6 else ModelType.MOBILE,
                             "Rec.ocr_version": OCRVersion.PPOCRV6 if v6 else OCRVersion.PPOCRV5, "Rec.lang_type": LangRec.CH if srv or v6 else LangRec.EN,
                             "Rec.model_type": ModelType.SERVER if srv else ModelType.MEDIUM if v6 else ModelType.MOBILE,
                             **({"EngineConfig.onnxruntime.intra_op_num_threads": threads, "EngineConfig.onnxruntime.inter_op_num_threads": 1} if threads else {})})

        def v5(im):
            r = E(bgr(im))
            return [] if r.boxes is None else [box(b, t, s) for b, t, s in zip(r.boxes, r.txts, r.scores)]
        if engine != "trocr":
            return lambda im: group(v5(im))
        import torch
        from transformers import TrOCRProcessor, VisionEncoderDecoderModel
        P = TrOCRProcessor.from_pretrained("microsoft/trocr-base-printed"); M = VisionEncoderDecoderModel.from_pretrained("microsoft/trocr-base-printed").eval()

        def tr(im):
            S, crops, at = v5(im), [], []
            for i, (x0, y0, x1, y1, *_) in enumerate(S):     # TrOCR squeezes a crop to a square: cut long lines into ~10:1 pieces
                h = max(1.0, y1 - y0); n = max(1, round((x1 - x0) / (h * 10)))
                for j in range(n):
                    c = im[max(0, int(y0) - 2):int(y1) + 3, max(0, int(x0 + (x1 - x0) * j / n) - 2):int(x0 + (x1 - x0) * (j + 1) / n) + 3]
                    if c.size:
                        crops.append(cv2.cvtColor(c, cv2.COLOR_GRAY2RGB)); at.append(i)
            T: dict = {}
            with torch.no_grad():
                for k in range(0, len(crops), 16):
                    o = M.generate(P(images=crops[k:k + 16], return_tensors="pt").pixel_values, max_new_tokens=40)
                    for i, t in zip(at[k:k + 16], P.batch_decode(o, skip_special_tokens=True)):
                        T.setdefault(i, []).append(t)
            return group([(*S[i][:4], " ".join(t), S[i][5]) for i, t in T.items()])
        return tr
    if engine.startswith("doctr"):
        from doctr.models import ocr_predictor
        M = ocr_predictor("db_resnet50", {"doctrvit": "vitstr_base", "doctrcrnn": "crnn_vgg16_bn"}.get(engine, "parseq"), pretrained=True, assume_straight_pages=True)
        if engine in ("doctrpfra", "doctrpfras", "doctrpfraq", "doctrpfraw"):      # the word reader taught on the PFRA sheets (pbp_rec_train.py); s = the same, words of like length read together; q = s with 8-bit weights; w = s, blank ends of the strips cut off (weights taught with --cut 1)
            import pbp_strips
            import torch
            pbp_strips.load(M.reco_predictor.model, torch.load("in/parseq_pfra.pt", map_location="cpu", weights_only=True))
            if engine == "doctrpfraw":
                pbp_strips.cut(M.reco_predictor.model)
            if engine == "doctrpfraq":
                M.reco_predictor.model = torch.ao.quantization.quantize_dynamic(M.reco_predictor.model.eval(), {torch.nn.Linear}, dtype=torch.qint8)
            if engine != "doctrpfra":
                M.reco_predictor = by_length(M.reco_predictor)
        elif engine != "doctr":                          # stock detection looks at a 1,024 px copy of the page: small typing
            M.det_predictor.pre_processor.resize.size = (1536, 1536)

        def dt(im):
            h, w = im.shape; W = []
            for b in M([cv2.cvtColor(im, cv2.COLOR_GRAY2RGB)]).pages[0].blocks:
                for ln in b.lines:
                    W += [(q.geometry[0][0] * w, q.geometry[0][1] * h, q.geometry[1][0] * w, q.geometry[1][1] * h, q.value, q.confidence * 100) for q in ln.words]
            return group(W)
        return dt
    raise SystemExit(f"unknown engine {engine}")


REAL = frozenset("""the and for left right end tackle guard middle pass passes passed complete incomplete intercepted punt punts kick kicks kickoff returns
returned gain loss yards yds down first downs rushing passing net total quarter time out score field goal good penalty offside holding fumble fumbled recovered
recovers sacked touchdown around over through line runs run carries sweep draw ball drive plays bounds sideline scoring visitor home attempts receiving
individual statistics team average long player off with number yardage interceptions intended deep short from""".split())


def real_words(L) -> tuple[int, float]:
    """(how many of the play / box words are on the page, their share of all words of three letters and more)"""
    import re
    t = [w for ln in L for r in ln for w in re.findall(r"[a-z]{3,}", str(r[4]).lower())]; k = sum(w in REAL for w in t)
    return k, k / max(1, len(t))


def lying(L) -> bool:
    """most longer words stand on end: the page is on its side, though this reader still knows its words (12-29: Browns' files 1978-85)"""
    t = [r[3] - r[1] > 1.5 * (r[2] - r[0]) for ln in L for r in ln if len(str(r[4])) >= 5]
    return len(t) >= 15 and sum(t) > .5 * len(t)


def read_turned(rd, im, enough: float = .30) -> tuple[list, int]:
    """(lines, degrees turned): some stored pages are upside down or on their side; one reader reads nonsense then, the other the right words in the wrong lines (12-27, 12-29)"""
    best = rd(im); k, share = real_words(best); deg = 0
    if lying(best):
        T = {d: rd(cv2.rotate(im, ROT[d])) for d in (90, 270)}; d = max(T, key=lambda x: real_words(T[x])[0])
        if real_words(T[d])[0] >= .5 * k and not lying(T[d]):
            return T[d], d
    if share < enough:
        for d in (180, 90, 270):
            L = rd(cv2.rotate(im, ROT[d])); n, sh = real_words(L)
            if n > k and n >= 8 and sh > share * 1.5:
                best, k, share, deg = L, n, sh, d
            if share >= enough:
                break
    return best, deg


WC, PC = ["key", "spec", "line", "word", "x0", "y0", "x1", "y1", "text", "conf"], ["key", "spec", "sec", "error", "turned"]
_RD = None


def _start(engine: str, threads: int) -> None:
    global _RD
    cv2.setNumThreads(threads)
    if engine.startswith("doctr"):
        import torch
        torch.set_num_threads(threads)
    _RD = reader(engine, threads)


def _one(a: tuple) -> tuple[list, tuple]:
    k, pdf, rot, spec = a; t, err, deg, W = time.time(), "", 0, []; prep = spec.split(":")[1]
    try:
        im = CLEAN[prep](render(pdf, rot)); L, deg = read_turned(_RD, im) if prep == "turn" else (_RD(im), 0)
        for li, ln in enumerate(L):
            W += [(k, spec, li, wi, *map(float, r[:4]), str(r[4]), float(r[5])) for wi, r in enumerate(ln)]
    except Exception as e:  # noqa: BLE001 - one bad page never sinks the job
        err = repr(e)[:300]
    return W, (k, spec, round(time.time() - t, 1), err, deg)


def fetch(repo: str, tag: str, name: str, to: Path) -> Path:
    import urllib.request
    for i in range(8):
        try:
            with urllib.request.urlopen(f"https://github.com/{repo}/releases/download/{tag}/{name}", timeout=120) as r, open(to, "wb") as f:
                while b := r.read(1 << 20):
                    f.write(b)
            return to
        except Exception as e:  # noqa: BLE001
            print("fetch", tag, name, repr(e)[:120], flush=True); time.sleep(15 * (i + 1))
    raise SystemExit(f"cannot fetch {tag}/{name}")


def pages_of(a, todo: list, tmp: Path):
    """(bundle number, page) of the whole job, one after the other; the next bundles are fetched while the pages of this one are read"""
    import hashlib
    from concurrent.futures import ThreadPoolExecutor
    sums: dict = {}
    for t in dict.fromkeys(u["tag"] for u in todo):
        sums[t] = json.load(open(fetch(a.repo, t, "bundle.json", tmp / f"{t}.json")))["shards"]

    def get(i: int):
        u = todo[i]; name = f"shard_{u['shard']:03d}.tar"; tar = fetch(a.repo, u["tag"], name, tmp / f"{i}_{name}")
        assert hashlib.sha256(tar.read_bytes()).hexdigest() == sums[u["tag"]][name]["sha256"], name
        with tarfile.open(tar) as tf:
            meta = json.load(tf.extractfile("pages.json")); ks = [k for k in u["keys"] if k in meta][: a.limit or None]
            J = [(k, tf.extractfile(f"{k}.pdf").read(), int(meta[k].get("rot") or 0), a.spec) for k in ks]
        tar.unlink(); return J
    with ThreadPoolExecutor(2) as ex:
        F = {i: ex.submit(get, i) for i in range(min(3, len(todo)))}
        for i in range(len(todo)):
            J = F.pop(i).result()
            if i + 3 < len(todo):
                F[i + 3] = ex.submit(get, i + 3)
            yield i, J


def bulk(a, out: Path) -> int:
    """the pages of one job. --procs N = N readers side by side, each with its share of the cores; --procs 0 = this machine is timed both ways on the first pages (two readers of two cores, one a core) and goes on the faster way"""
    import multiprocessing as mp
    import os
    todo = json.load(open(a.plan))[str(a.job)]; tmp = out.parent / "bundles"; tmp.mkdir(exist_ok=True); t0 = time.time(); cores = os.cpu_count() or 2; eng = a.spec.split(":")[0]
    want: dict = {}; W: dict = {}; P: dict = {}; n = bad = 0; src = pages_of(a, todo, tmp); at: dict = {}; ready: list = []; more = True

    def take(k: int) -> list:
        """the next k pages of the job (fewer at its end)"""
        nonlocal more
        while more and len(ready) < k:
            x = next(src, None)
            if x is None:
                more = False
            else:
                i, J = x; want[i] = len(J); W[i], P[i] = [], []; at.update({j[0]: i for j in J}); ready.extend(J)
                if not J:
                    done(i)
        q = ready[:k]; del ready[:k]; return q

    def done(i: int) -> None:
        """a bundle is through: on the disk at once, so that a job cut off by its time limit keeps it"""
        nonlocal n, bad
        pd.DataFrame(W.pop(i), columns=WC).to_parquet(out / f"words_{i:03d}.parquet", index=False); p = P.pop(i); pd.DataFrame(p, columns=PC).to_parquet(out / f"pages_{i:03d}.parquet", index=False); n += len(p); bad += sum(bool(x[3]) for x in p)
        print(f"{i + 1}/{len(todo)} bundles, {n} pages, {(time.time() - t0) / max(1, n):.1f} s a page, {bad} errors, not in bundle {len(todo[i]['keys']) - len(p) if not a.limit else '-'}", flush=True)

    def keep(r) -> float:
        w, p = r; i = at[p[0]]; W[i] += w; P[i].append(p)
        if len(P[i]) == want[i]:
            done(i)
        return p[2]
    pool = lambda k: mp.get_context("spawn").Pool(k, _start, (eng, max(1, cores // k)))  # noqa: E731
    if a.procs > 0:
        best = a.procs
    else:
        ways = sorted({min(2, cores), cores}); T = take(a.trial * len(ways)); rate = {}
        for x, k in enumerate(ways):                     # every other page goes to each way: pages of one bundle are alike
            with pool(k) as o:
                s = [keep(r) for r in o.imap_unordered(_one, T[x::len(ways)])]
            s = s[k:] or s; rate[k] = k / max(.01, sum(s) / max(1, len(s)))           # the first page of each reader still loads things
        best = max(rate, key=rate.get); print("readers side by side: pages a second", {k: round(v, 3) for k, v in rate.items()}, "->", best, flush=True)
    with pool(best) as o:
        while q := take(best * 60):
            for r in o.imap_unordered(_one, q):
                keep(r)
    assert not W, f"bundles not finished: {sorted(W)}"
    return 1 if bad * 10 > n else 0


def main() -> int:
    ap = argparse.ArgumentParser(); ap.add_argument("--pages"); ap.add_argument("--spec", required=True)
    ap.add_argument("--plan"); ap.add_argument("--job"); ap.add_argument("--repo"); ap.add_argument("--procs", type=int, default=1); ap.add_argument("--trial", type=int, default=24)
    ap.add_argument("--out", required=True); ap.add_argument("--limit", type=int, default=0); a = ap.parse_args()
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    if a.plan:
        return bulk(a, out)
    engine, prep = a.spec.split(":")
    rd, W, P = reader(engine), [], []
    with tarfile.open(a.pages) as tf:
        meta = json.load(tf.extractfile("pages.json"))
        for n, k in enumerate(sorted(meta)[: a.limit or None], 1):
            t, err, deg = time.time(), "", 0
            try:
                im = CLEAN[prep](render(tf.extractfile(f"{k}.pdf").read(), int(meta[k].get("rot") or 0)))
                L, deg = read_turned(rd, im) if prep == "turn" else (rd(im), 0)
                for li, ln in enumerate(L):
                    W += [(k, a.spec, li, wi, *map(float, r[:4]), str(r[4]), float(r[5])) for wi, r in enumerate(ln)]
            except Exception as e:  # noqa: BLE001 - one bad page never sinks the shard
                err = repr(e)[:300]
            P.append((k, a.spec, round(time.time() - t, 1), err, deg))
            if n % 10 == 0:
                print(n, "pages", round(sum(p[2] for p in P) / n, 1), "s/page", flush=True)
    pd.DataFrame(W, columns=["key", "spec", "line", "word", "x0", "y0", "x1", "y1", "text", "conf"]).to_parquet(out / "words.parquet", index=False)
    pd.DataFrame(P, columns=["key", "spec", "sec", "error", "turned"]).to_parquet(out / "pages.parquet", index=False)
    bad = [p[3] for p in P if p[3]]
    print(dict(spec=a.spec, pages=len(P), sec_per_page=round(sum(p[2] for p in P) / max(1, len(P)), 1), errors=len(bad), first=bad[:2]))
    return 1 if len(bad) * 10 > len(P) else 0


if __name__ == "__main__":
    raise SystemExit(main())
