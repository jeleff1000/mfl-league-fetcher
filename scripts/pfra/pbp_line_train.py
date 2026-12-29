"""PFRA typed play-by-play: teach a small language model what each word of a typed line is (pfra_pbp_line_train.yml).

Bundle = lines.parquet (game, season, page, prev, text, next, kind, tags, held), one row per typed line, words split at spaces. `tags` per word: O nothing, R ran,
C caught, I meant for, P threw, S sacked, G gain, GN loss, Z no gain, - do not teach. `kind`: other, run, caught, fell, sack, kick, wiped (a penalty took it back).
The line is read with the line before and behind it. Two things keep it from learning men by heart: names are swapped for other names, letters are misread on purpose.
Games marked `held` are never trained on; the exam is on them.
    python scripts/pfra/pbp_line_train.py --bundle lines.parquet --base google/electra-small-discriminator --lr 1e-4 --epochs 3 --minutes 240 --out out
Output: model/ (weights + tokenizer), exam.json
"""
from __future__ import annotations

import argparse
import collections
import json
import random
import re
import time
from pathlib import Path

import numpy as np
import pandas as pd
import torch
from torch import nn
from transformers import AutoConfig, AutoModel, AutoTokenizer, get_linear_schedule_with_warmup

TAGS = ["O", "R", "C", "I", "P", "S", "G", "GN", "Z"]
KINDS = ["other", "run", "caught", "fell", "sack", "kick", "wiped"]
MEN = {"R", "C", "I", "P", "S"}
LIKE = {"a": "eos", "b": "h6", "c": "eo", "d": "cl", "e": "cao", "f": "tr", "g": "q9", "h": "bn", "i": "l1t", "k": "x", "l": "1it", "m": "nr", "n": "umr", "o": "0ce", "r": "nt", "s": "a5", "t": "fl", "u": "nv", "v": "yu", "w": "vm", "y": "v"}


class Reader(nn.Module):
    """tag scores for every token and kind scores for the line"""

    def __init__(self, base: str, config=None):
        super().__init__()
        self.body = AutoModel.from_pretrained(base) if config is None else AutoModel.from_config(config); n = self.body.config.hidden_size
        self.drop = nn.Dropout(.1); self.tag = nn.Linear(n, len(TAGS)); self.kind = nn.Linear(n, len(KINDS))

    def forward(self, ids, mask):
        h = self.drop(self.body(input_ids=ids, attention_mask=mask).last_hidden_state)
        return self.tag(h), self.kind(h[:, 0])


def encode(tok, prev: str, ws: list[str], nxt: str, room: int = 128):
    """tokens of the line in the middle with a bit of its neighbours: (ids, place of each word's first token or -1)"""
    a = tok.encode(prev, add_special_tokens=False)[-24:]; c = tok.encode(nxt, add_special_tokens=False)[:24]; ids = [tok.cls_token_id, *a, tok.sep_token_id]; at = []
    for w in ws:
        t = tok.encode(w if tok.do_lower_case_ else " " + w, add_special_tokens=False)
        if not t or len(ids) + len(t) + len(c) + 2 > room:
            at.append(-1); continue
        at.append(len(ids)); ids += t
    return ids + [tok.sep_token_id, *c, tok.sep_token_id], at


def tokenizer(base: str):
    t = AutoTokenizer.from_pretrained(base); t.do_lower_case_ = t.tokenize("Smith")[0] == "smith" or "uncased" in base or "electra" in base
    return t


def begin(base: str, start: str = ""):
    """(tokenizer, model): from the public base, or from a model trained here before, so a new wave of games adds to what it knows"""
    if not start:
        return tokenizer(base), Reader(base)
    tok = tokenizer(start); m = Reader(start, AutoConfig.from_pretrained(start)); m.load_state_dict(torch.load(Path(start) / "reader.pt", map_location="cpu", weights_only=True))
    return tok, m


def misread(w: str, rng: random.Random, p: float) -> str:
    return "".join(rng.choice(LIKE[c.lower()]) if c.lower() in LIKE and rng.random() < p else "" if rng.random() < p / 6 else c for c in w)


def changed(r, names: list[str], rng: random.Random):
    """a copy of the line with other men and a few misread letters; the figures stay as they are"""
    ws, tags = r.text.split(), r.tags.split(); swap = rng.random() < .5; noise = rng.choice((0, 0, .03, .08))
    out = []
    for w, t in zip(ws, tags):
        if t in MEN and swap:
            w = re.sub(r"[A-Za-z][A-Za-z'\-]{2,}", lambda m: rng.choice(names) if rng.random() < .97 else m.group(), w, count=1)
        if noise and not re.search(r"\d", w):
            w = misread(w, rng, noise) or w
        out.append(w)
    return out, tags


def batches(rows, tok, names, rng, bs: int, learn: bool):
    X = []
    for r in rows:
        ws, tags = changed(r, names, rng) if learn else (r.text.split(), r.tags.split())
        pv, nx = ("" if learn and rng.random() < .15 else q for q in (r.prev, r.next)); ids, at = encode(tok, pv, ws, nx); X.append((ids, at, tags, r))
    order = sorted(range(len(X)), key=lambda i: len(X[i][0])); parts = [order[i:i + bs] for i in range(0, len(order), bs)]
    if learn:
        rng.shuffle(parts)
    for p in parts:
        n = max(len(X[i][0]) for i in p); ids = torch.full((len(p), n), tok.pad_token_id); mask = torch.zeros((len(p), n), dtype=torch.long); y = torch.full((len(p), n), -100); k = torch.full((len(p),), -100)
        for a, i in enumerate(p):
            s, at, tags, r = X[i]; ids[a, :len(s)] = torch.tensor(s); mask[a, :len(s)] = 1; k[a] = KINDS.index(r.kind)
            for q, t in zip(at, tags):
                if q >= 0 and t != "-":
                    y[a, q] = TAGS.index(t)
        yield ids, mask, y, k, [X[i] for i in p]


def exam(model, rows, tok) -> dict:
    model.eval(); C = collections.Counter(); T = collections.defaultdict(collections.Counter); miss = []
    with torch.inference_mode():
        for ids, mask, y, k, X in batches(rows, tok, [], random.Random(0), 128, False):
            a, b = model(ids, mask); a, b = a.argmax(-1), b.argmax(-1)
            for i, (_, at, tags, r) in enumerate(X):
                got = ["O" if q < 0 else TAGS[a[i, q]] for q in at]; ok = all(g == t for g, t in zip(got, tags) if t != "-"); kd = KINDS[b[i]]; era = "78-89" if r.season < 1990 else "90+"
                for z in ("all", era, r.kind):
                    C[z, "n"] += 1; C[z, "words right"] += ok; C[z, "kind right"] += kd == r.kind; C[z, "both"] += ok and kd == r.kind
                for g, t in zip(got, tags):
                    if t != "-":
                        T[t]["n"] += 1; T[t]["found"] += g == t; T[g]["said"] += 1
                if not (ok and kd == r.kind) and r.kind != "other":
                    miss.append((r.kind, kd, " ".join(w if t == g else f"{w}<{t}:{g}>" for w, t, g in zip(r.text.split(), tags, got))))
    model.train(); zs = sorted({z for z, _ in C}); random.Random(1).shuffle(miss)
    return dict(lines={z: dict(n=C[z, "n"], **{q: round(100 * C[z, q] / C[z, "n"], 1) for q in ("words right", "kind right", "both")}) for z in zs},
                tags={t: dict(n=c["n"], found=round(100 * c["found"] / max(1, c["n"]), 1), right=round(100 * c["found"] / max(1, c["said"]), 1)) for t, c in T.items()}, wrong=miss[:120])


def main() -> int:
    ap = argparse.ArgumentParser(); ap.add_argument("--bundle", required=True); ap.add_argument("--out", required=True); ap.add_argument("--base", default="google/electra-small-discriminator"); ap.add_argument("--lr", type=float, default=1e-4)
    ap.add_argument("--epochs", type=int, default=3); ap.add_argument("--minutes", type=float, default=240); ap.add_argument("--bs", type=int, default=32); ap.add_argument("--limit", type=int, default=0); ap.add_argument("--start", default="", help="folder of a model made here before: go on from it instead of from the base")
    a = ap.parse_args(); out = Path(a.out); (out / "model").mkdir(parents=True, exist_ok=True); rng = random.Random(7); torch.manual_seed(7); t0 = time.time()
    d = pd.read_parquet(a.bundle); held = list(d[d.held].itertuples()); d = d[~d.held]; d = d.sample(min(a.limit, len(d)), random_state=7) if a.limit else d; rows = list(d.itertuples()); rng.shuffle(held); held = held[:12000]
    names = sorted({m.group().title() for r in rows for w, t in zip(r.text.split(), r.tags.split()) if t in MEN and (m := re.search(r"[A-Za-z][A-Za-z'\-]{2,}", w))})
    tok, model = begin(a.base, a.start); opt = torch.optim.AdamW(model.parameters(), lr=a.lr, weight_decay=.01); steps = a.epochs * (len(rows) // a.bs + 1); plan = get_linear_schedule_with_warmup(opt, min(500, steps // 10), steps)
    w = torch.tensor([.5 if t == "O" else 1. for t in TAGS]); lt = nn.CrossEntropyLoss(weight=w, ignore_index=-100); lk = nn.CrossEntropyLoss(ignore_index=-100); n = 0; log = []; stop = False
    if a.start:
        e = exam(model, held, tok); e["epoch"] = e["step"] = 0; log.append(e); print("BEFORE", json.dumps({q: v for q, v in e.items() if q != "wrong"}), flush=True)
    print(len(rows), "lines to learn from,", len(held), "in the exam,", len(names), "names,", steps, "steps", flush=True)
    for ep in range(a.epochs):
        rng.shuffle(rows)
        for at in range(0, len(rows), 20000):
            for ids, mask, y, k, _ in batches(rows[at:at + 20000], tok, names, rng, a.bs, True):
                p, q = model(ids, mask); loss = lt(p.view(-1, len(TAGS)), y.view(-1)) + .5 * lk(q, k); opt.zero_grad(); loss.backward(); nn.utils.clip_grad_norm_(model.parameters(), 1.); opt.step(); plan.step(); n += 1
                if n % 200 == 0:
                    print("step", n, "loss", round(float(loss), 3), round(time.time() - t0), "s", flush=True)
                if time.time() - t0 > a.minutes * 60:
                    stop = True; break
            if stop:
                break
        e = exam(model, held, tok); e["epoch"] = ep + 1; e["step"] = n; log.append(e); print(json.dumps({q: v for q, v in e.items() if q != "wrong"}), flush=True)
        torch.save(model.state_dict(), out / "model" / "reader.pt"); model.body.config.save_pretrained(out / "model"); tok.save_pretrained(out / "model"); json.dump(dict(base=a.base, lr=a.lr, lines=len(rows), seconds=round(time.time() - t0), epochs=log), open(out / "exam.json", "w"), indent=1)
        if stop:
            break
    print(*(" | ".join(x) for x in log[-1]["wrong"][:40]), sep="\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
