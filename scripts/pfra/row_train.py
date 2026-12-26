"""N24 ROW READER (12-26): reads a FIS row's whole strip - first printed column rule to the last - as one CTC sequence,
the values with '|' at every printed rule ('|18|56|3.10|16|0|'): the columns are found by the reader, not by a box cut.

Bundle (a public release, private repo scratch builder rowlabels.py): meta.parquet (key, side, sec, row, label, shard, i),
strips_NNN.npz (imgs: N x 48 x 640 uint8, white-padded on the right), init.pt (the production box reader, crnn_ed0.pt:
its image layers start this reader), bundle.json (sha256 of every file). Labels = the grid pilot's own reads of rows its
table PROVES (columns add up to their printed totals, the AVG equals yds / count with its point placed, row checks and ink
agree) - no keying, never a test / gold / keyed page.

Training: the first three conv blocks frozen (stroke detectors, from the box reader), the last two + a BiGRU head trained;
4% of pages held out (validation: rows read exactly, cells right where the separators line up); the best epoch saved.
    python row_train.py --bundle B --out O [--epochs 4] [--threads N] [--max-minutes 300]
"""
import argparse, hashlib, json, time, zlib
from pathlib import Path
import numpy as np, pandas as pd, torch, torch.nn as nn, cv2

RV = "0123456789.-/|"
R2I = {c: i + 1 for i, c in enumerate(RV)}
H, W = 48, 640


def _blk(i, o, p):
    return [nn.Conv2d(i, o, 3, padding=1), nn.BatchNorm2d(o), nn.ReLU()] + ([nn.MaxPool2d(p)] if p else [])


class RowCRNN(nn.Module):
    FROZEN = 12   # modules of cnn: the first three blocks (conv, bn, relu, pool) - from the box reader, not trained

    def __init__(s):
        super().__init__()
        s.cnn = nn.Sequential(*_blk(1, 32, 2), *_blk(32, 64, 2), *_blk(64, 128, (2, 1)), *_blk(128, 128, (2, 1)), *_blk(128, 128, (3, 1)))
        s.rnn = nn.GRU(128, 128, bidirectional=True, batch_first=True)
        s.fc = nn.Linear(256, len(RV) + 1)

    def forward(s, x):
        with torch.no_grad():
            f = s.cnn[:s.FROZEN](x)
        f = s.cnn[s.FROZEN:](f)
        o, _ = s.rnn(f.squeeze(2).permute(0, 2, 1))
        return s.fc(o)


def decode(lp):
    out = []
    for seq in lp.argmax(-1).tolist():
        s, p = [], 0
        for k in seq:
            if k != p and k:
                s.append(RV[k - 1])
            p = k
        out.append("".join(s))
    return out


def to_tensor(imgs):
    return torch.from_numpy(1 - np.stack(imgs).astype(np.float32) / 255.)[:, None]


def augment(im, rng):
    """mild: a strip is long, so rotation stays under a degree; shifts, scale, stroke weight, contrast, noise"""
    a = rng.uniform(-0.6, 0.6); sc = rng.uniform(0.93, 1.07)
    M = cv2.getRotationMatrix2D((W / 2, H / 2), a, sc); M[0, 2] += rng.uniform(-8, 8); M[1, 2] += rng.uniform(-3, 3)
    im = cv2.warpAffine(im, M, (W, H), borderValue=255)
    r = rng.random()
    if r < 0.2:
        im = cv2.erode(im, np.ones((2, 2), np.uint8))
    elif r < 0.4:
        im = cv2.dilate(im, np.ones((2, 2), np.uint8))
    g = rng.uniform(0.7, 1.3)
    return np.clip(255 - (255 - im.astype(np.float32)) * g + rng.normal(0, 5, im.shape), 0, 255).astype(np.uint8)


def cells_of(s):
    return s.split("|")[1:-1] if s.startswith("|") and s.endswith("|") else None


def score(pred, lab):
    rows = sum(p == l for p, l in zip(pred, lab))
    ok = tot = aligned = 0
    for p, l in zip(pred, lab):
        lc, pc = cells_of(l), cells_of(p)
        tot += len(lc)
        if pc is not None and len(pc) == len(lc):
            aligned += 1; ok += sum(a == b for a, b in zip(pc, lc))
    return dict(rows=rows / max(1, len(lab)), cells=ok / max(1, tot), aligned=aligned / max(1, len(lab)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bundle", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--epochs", type=int, default=4); ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--bs", type=int, default=32); ap.add_argument("--lr", type=float, default=1e-3)
    ap.add_argument("--max-minutes", type=float, default=300); ap.add_argument("--limit", type=int, default=0)
    a = ap.parse_args()
    torch.set_num_threads(a.threads); torch.manual_seed(7)
    B, O = Path(a.bundle), Path(a.out); O.mkdir(parents=True, exist_ok=True)
    t_start = time.time()
    meta = pd.read_parquet(B / "meta.parquet")
    meta = meta[meta.label.str.len() > 0].reset_index(drop=True)
    if a.limit:
        meta = meta.sample(min(a.limit, len(meta)), random_state=7).reset_index(drop=True)
    shards = {int(s): np.load(B / f"strips_{int(s):03d}.npz")["imgs"] for s in sorted(meta["shard"].unique())}
    val_page = meta.key.map(lambda k: zlib.crc32(k.encode()) % 25 == 0)        # 4% of pages, fixed
    tr, va = meta[~val_page].reset_index(drop=True), meta[val_page].reset_index(drop=True)
    print("train rows", len(tr), "val rows", len(va), "pages", meta.key.nunique(), flush=True)
    net = RowCRNN()
    init = torch.load(B / "init.pt", map_location="cpu")
    got = net.cnn.load_state_dict({k[4:]: v for k, v in init.items() if k.startswith("cnn.")})
    print("image layers from the box reader:", got, flush=True)
    for p in net.cnn[:RowCRNN.FROZEN].parameters():
        p.requires_grad = False
    params = [p for p in net.parameters() if p.requires_grad]
    opt = torch.optim.AdamW(params, a.lr, weight_decay=1e-4)
    steps = a.epochs * (len(tr) // a.bs)
    sched = torch.optim.lr_scheduler.OneCycleLR(opt, a.lr, total_steps=max(1, steps), pct_start=0.1)
    ctc = nn.CTCLoss(blank=0, zero_infinity=True)
    rng = np.random.default_rng(7)
    vimgs = [shards[s][i] for s, i in zip(va["shard"], va.i)]

    def evaluate():
        net.eval(); P = []
        with torch.no_grad():
            for j in range(0, len(vimgs), 256):
                P += decode(net(to_tensor(vimgs[j:j + 256])).log_softmax(-1))
        net.train(); net.cnn[:RowCRNN.FROZEN].eval()
        return score(P, list(va.label)), P
    log, best, step = [], -1.0, 0
    net.train(); net.cnn[:RowCRNN.FROZEN].eval()                # frozen batch-norm keeps the box reader's statistics
    stop = False
    for ep in range(a.epochs):
        order = rng.permutation(len(tr)); t0 = time.time(); run = 0.0
        for b in range(0, len(order) - a.bs + 1, a.bs):
            ix = order[b:b + a.bs]
            imgs = [augment(shards[int(tr.at[i, "shard"])][int(tr.at[i, "i"])], rng) for i in ix]
            labs = [tr.at[i, "label"] for i in ix]
            lp = net(to_tensor(imgs)).log_softmax(-1)
            tg = torch.tensor([R2I[c] for l in labs for c in l])
            loss = ctc(lp.permute(1, 0, 2), tg, torch.full((len(ix),), lp.shape[1], dtype=torch.long),
                       torch.tensor([len(l) for l in labs]))
            opt.zero_grad(); loss.backward(); nn.utils.clip_grad_norm_(params, 5.0); opt.step()
            if step < steps:
                sched.step()
            step += 1; lv = float(loss.detach()); run = 0.98 * run + 0.02 * lv if step > 1 else lv
            if step % 200 == 0:
                print(f"ep {ep} step {step} loss {run:.3f} {(time.time() - t0) / (b // a.bs + 1):.2f}s/batch", flush=True)
            if (time.time() - t_start) / 60 > a.max_minutes:
                stop = True; break
        m, P = evaluate()
        m.update(epoch=ep, minutes=round((time.time() - t_start) / 60, 1), loss=round(run, 4)); log.append(m)
        print("VAL", m, flush=True)
        if m["cells"] > best:
            best = m["cells"]
            torch.save(net.state_dict(), O / "row_crnn.pt")
            pd.DataFrame(dict(key=va.key, side=va.side, sec=va.sec, row=va.row, label=va.label, pred=P)).to_parquet(O / "val_reads.parquet", index=False)
        (O / "log.json").write_text(json.dumps(dict(log=log, best_cells=best, vocab=RV, frozen=RowCRNN.FROZEN), indent=1))
        if stop:
            print("time budget reached: stopped with the best epoch saved", flush=True)
            break
    if (O / "row_crnn.pt").exists():
        (O / "row_crnn.sha256").write_text(hashlib.sha256((O / "row_crnn.pt").read_bytes()).hexdigest())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
