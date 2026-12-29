"""docTR's word reader (parseq) made cheaper without a new engine: 95% of its time goes into the picture half, which always looks at a strip of 128 px, however short the word is.

cut()   the strip ends after the widest word of its batch: words stand at the left, the rest is padding (12-29: the words of the PFRA sheets fill 59% of their strips, 61% in
        batches of 32 sorted by shape). A reader that never learned on cut strips loses words by it (95 -> 85% of plain words): only for weights taught with --cut 1.
slim()  a picture half of fewer layers, as many as the weights hold.
"""
from __future__ import annotations

import re

import torch


def _part(model, name: str):
    return next(m for m in model.modules() if type(m).__name__ == name)


def cut(model):
    """changes the model in place; the same weights still fit"""
    pe = _part(model, "PatchEmbedding"); rows, cols = pe.grid_size; wide = pe.patch_size[1]; pad = float((0 - model.cfg["mean"][0]) / model.cfg["std"][0])

    def forward(x: torch.Tensor) -> torch.Tensor:
        ink = ((x[:, 0] - pad).abs() > 1e-4).any(0).any(0).nonzero(); c = min(cols, max(1, -(-(int(ink.max()) + 1) // wide))) if len(ink) else 1
        p = pe.projection(x[..., : c * wide]).flatten(2).transpose(1, 2); at = pe.positions
        return torch.cat([pe.cls_token.expand(len(x), -1, -1), p], 1) + torch.cat([at[:, :1], at[:, 1:].reshape(1, rows, cols, -1)[:, :, :c].reshape(1, rows * c, -1)], 1)
    pe.forward = forward
    return model


def layers(weights: dict) -> int:
    """how many layers the picture half of these weights has"""
    return 1 + max(int(m.group(1)) for k in weights if (m := re.match(r"feat_extractor\..*?attention\.(\d+)\.", k)))


def slim(model, keep: list[int]):
    """only these layers of the picture half stay, in this order"""
    b = _part(model, "EncoderBlock")
    for part in ("attention", "position_feed_forward"):
        setattr(b, part, torch.nn.ModuleList([getattr(b, part)[i] for i in keep]))
    b.num_layers = len(keep)
    return model


def load(model, weights: dict):
    """the weights of a round (half precision), whatever the number of their layers"""
    b = _part(model, "EncoderBlock"); n = layers(weights)
    if n < b.num_layers:
        slim(model, list(range(n)))
    model.load_state_dict({k: v.float() if v.is_floating_point() else v for k, v in weights.items()})
    return model


def like_shapes(order: list[int], shape, bs: int, rng) -> list[list[int]]:
    """batches of words of like shape, in a new order every time: what a sorted page gives the reader"""
    out = []
    for i in range(0, len(order), bs * 40):
        part = sorted(order[i:i + bs * 40], key=lambda j: shape[j]); out += [part[k:k + bs] for k in range(0, len(part) - bs + 1, bs)]
    rng.shuffle(out)
    return out
