"""P15 (12-28): the digit and name readers trained on the supertable's expected values of OTHER games (expected_train.py), as the page
worker uses them. white(): what they are shown. Fold: one reader a fold of games; a page is read only by the reader that never saw its
game, so what is read stays an independent witness.  Fleet: scripts/pfra/white_paper.py is a verbatim copy."""
from __future__ import annotations

import hashlib
from pathlib import Path

import numpy as np

FOLDS = 4


def fold_of(game) -> int:
    return int(hashlib.sha256(str(game).encode()).hexdigest(), 16) % FOLDS


def white(X):
    """boxes (n x h x w) on white paper with black ink, whatever the scan's grey. The paper is the grey most of the box has; the white frame
    around the box and the ruled lines painted out are left out. On the sheets scanned grey a plain 0 was read as 2 (12-28)"""
    X = np.asarray(X); out = X; near = np.ones(25)
    for i, x in enumerate(X):
        some = x < 254; r = np.flatnonzero(some.any(1)); c = np.flatnonzero(some.any(0))
        if not len(r):
            continue
        q = x[r[0]:r[-1] + 1, c[0]:c[-1] + 1]; n = np.bincount(q.ravel(), minlength=256)
        if n[246:].sum() > .45 * q.size:                 # white paper already
            continue
        peak = np.convolve(n[:246], near, 'same'); peak[:70] = 0; paper = int(peak.argmax()); dark = float(np.percentile(q, 1))
        if peak[paper] > .3 * q.size and paper - dark > 25:
            out = X.copy() if out is X else out; hi = .86 * paper
            out[i] = np.clip((x.astype(np.float32) - dark) / max(hi - dark, 1.) * 255, 0, 255).astype(np.uint8)
    return out


class Fast:
    """a trained box or name reader compiled for reading only (12-29): 4 ms a box instead of 10, the same figures to 0.00001. The layers behind the
    pictures stay as they are, so any number of boxes goes in"""

    def __init__(self, net):
        import torch
        eg = torch.rand(4, 1, 48, 160)
        with torch.no_grad():
            self.cnn = torch.jit.optimize_for_inference(torch.jit.freeze(torch.jit.trace(net.cnn, eg).eval()))
        self.rnn, self.fc = net.rnn, net.fc

    def __call__(self, x):
        import torch
        with torch.no_grad():
            o, _ = self.rnn(self.cnn(x).squeeze(2).permute(0, 2, 1)); return self.fc(o)


class Learned:
    """a trained reader behind the same call as the old ones: grey scans are made white first. strokes: it reads a lone stroke itself
    (a 1, or the rest of a printed line = nothing written), where the old readers take every lone stroke for a 1 by rule"""
    strokes = True

    def __init__(self, net):
        self.net = net

    def __call__(self, x):
        import torch
        im = white(((1 - x[:, 0]) * 255).round().clamp(0, 255).byte().numpy())
        return self.net(torch.from_numpy(1 - im.astype(np.float32) / 255.)[:, None])


def load(folder) -> dict:
    """{family: {fold: (digit reader, name reader)}} from <folder>/<family>/digits_<k>.pt + names_<k>.pt; {} where there are none"""
    import torch

    from crnn import CRNN
    from grid_worker import NCRNN

    def one(kind, p):
        n = kind(); n.load_state_dict(torch.load(p, map_location="cpu", weights_only=True)); n.eval(); return Learned(Fast(n))
    out = {}
    for d in sorted(p for p in Path(folder).glob("*") if (p / "digits_0.pt").exists()):
        out[d.name] = {k: (one(CRNN, d / f"digits_{k}.pt"), one(NCRNN, d / f"names_{k}.pt")) for k in range(FOLDS)}
    return out
