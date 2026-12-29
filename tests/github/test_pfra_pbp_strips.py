"""The cheaper word reader: strips end after the widest word of a batch, positions stay where they were, a slim picture half loads its own weights."""
import random
import sys
from pathlib import Path

import pytest

torch = pytest.importorskip("torch")
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts" / "pfra"))
import pbp_strips as S  # noqa: E402

PAD = (0 - .694) / .299


class PatchEmbedding(torch.nn.Module):
    def __init__(self):
        super().__init__(); self.patch_size, self.grid_size = (4, 8), (8, 16); self.cls_token = torch.nn.Parameter(torch.randn(1, 1, 6)); self.positions = torch.nn.Parameter(torch.randn(1, 129, 6)); self.projection = torch.nn.Conv2d(3, 6, (4, 8), (4, 8))

    def forward(self, x):
        return torch.cat([self.cls_token.expand(len(x), -1, -1), self.projection(x).flatten(2).transpose(1, 2)], 1) + self.positions


class EncoderBlock(torch.nn.Module):
    def __init__(self, n):
        super().__init__(); self.num_layers = n; self.attention = torch.nn.ModuleList([torch.nn.Linear(6, 6) for _ in range(n)]); self.position_feed_forward = torch.nn.ModuleList([torch.nn.Linear(6, 6) for _ in range(n)])

    def forward(self, x):
        for i in range(self.num_layers):
            x = self.position_feed_forward[i](self.attention[i](x))
        return x


class Model(torch.nn.Module):
    def __init__(self, n=4):
        super().__init__(); self.cfg = {"mean": (.694,) * 3, "std": (.299,) * 3}; self.feat_extractor = torch.nn.Sequential(PatchEmbedding(), EncoderBlock(n))

    def forward(self, x):
        return self.feat_extractor(x)


def _strips(*wide):
    x = torch.full((len(wide), 3, 32, 128), PAD)
    for i, w in enumerate(wide):
        x[i, :, :, :w] = torch.rand(3, 32, w)
    return x


@pytest.mark.parametrize("wide,cols", [((20, 41), 6), ((40, 8), 5), ((128, 3), 16), ((1,), 1)])
def test_the_strip_ends_after_the_widest_word_and_keeps_its_places(wide, cols):
    torch.manual_seed(1); m = Model(); x = _strips(*wide); full = m.feat_extractor[0](x); got = S.cut(m).feat_extractor[0](x)
    assert got.shape == (len(wide), 1 + 8 * cols, 6)
    grid = full[:, 1:].reshape(len(wide), 8, 16, 6)[:, :, :cols].reshape(len(wide), -1, 6)
    assert torch.allclose(got, torch.cat([full[:, :1], grid], 1), atol=1e-5)


def test_an_empty_strip_does_not_stop_the_page():
    assert S.cut(Model()).feat_extractor[0](_strips(0)).shape == (1, 9, 6)


def test_a_slim_reader_loads_into_a_full_one():
    torch.manual_seed(2); a = Model(6); full = [p.clone() for p in a.feat_extractor[1].attention[4].parameters()]; S.slim(a, [0, 2, 4]); w = {k: v.half() for k, v in a.state_dict().items()}
    assert S.layers(w) == 3; b = S.load(Model(6), w); assert b.feat_extractor[1].num_layers == 3
    assert torch.allclose(b.feat_extractor[1].attention[2].weight, full[0], atol=1e-3); x = _strips(30, 60); assert torch.allclose(b(x), S.load(Model(3), w)(x), atol=1e-4)


def test_batches_of_like_shape_hold_every_word_once():
    rng = random.Random(3); shape = {i: rng.random() * 8 for i in range(1000)}; order = list(shape); rng.shuffle(order); out = S.like_shapes(order, shape, 16, rng); got = [i for b in out for i in b]
    assert len(got) == len(set(got)) >= 1000 - 2 * 16 and all(len(b) == 16 for b in out)
    assert sum(max(shape[i] for i in b) - min(shape[i] for i in b) for b in out) / len(out) < 1
