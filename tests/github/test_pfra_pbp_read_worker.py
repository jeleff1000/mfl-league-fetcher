"""The play-by-play page reader's job loop: every page of every bundle is read once and kept with its own bundle, whichever way the machine works."""
import hashlib
import io
import json
import sys
import tarfile
from pathlib import Path

import pytest

pytest.importorskip("cv2")
fitz = pytest.importorskip("fitz")
pd = pytest.importorskip("pandas")
pytest.importorskip("pyarrow")
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts" / "pfra"))
import pbp_read_worker as W  # noqa: E402


def _pdf(w: int) -> bytes:
    d = fitz.open(); d.new_page(width=w, height=50); return d.tobytes()


@pytest.fixture
def job(tmp_path, monkeypatch):
    """5 bundles of 1, 7, 0 wanted-but-missing, 4 and 9 pages"""
    store, todo, shards, wide = tmp_path / "rel", [], {}, {}
    store.mkdir()
    for b, n in enumerate((1, 7, 0, 4, 9)):
        keys = [f"b{b}p{i:03d}" for i in range(n)]; name = f"shard_{b:03d}.tar"
        with tarfile.open(store / name, "w") as tf:
            files = {f"{k}.pdf": _pdf(100 + 20 * b + i) for i, k in enumerate(keys)}; files["pages.json"] = json.dumps({k: {"rot": 0} for k in keys}).encode()
            for f, body in files.items():
                t = tarfile.TarInfo(f); t.size = len(body); tf.addfile(t, io.BytesIO(body))
        wide.update({k: 100 + 20 * b + i for i, k in enumerate(keys)}); shards[name] = {"sha256": hashlib.sha256((store / name).read_bytes()).hexdigest()}
        todo.append({"tag": "t", "shard": b, "keys": keys + (["gone"] if not n else [])})
    (store / "bundle.json").write_text(json.dumps({"shards": shards})); (tmp_path / "plan.json").write_text(json.dumps({"7": todo}))
    monkeypatch.setattr(W, "fetch", lambda repo, tag, name, to: (to.write_bytes((store / name).read_bytes()), to)[1])
    return tmp_path, todo, wide


@pytest.mark.parametrize("procs", ["0", "2"])
def test_every_page_once_and_with_its_bundle(job, monkeypatch, procs):
    tmp, todo, wide = job; out = tmp / "out"
    monkeypatch.setattr(sys, "argv", ["x", "--plan", str(tmp / "plan.json"), "--job", "7", "--repo", "r", "--procs", procs, "--trial", "4", "--spec", "echo:raw", "--out", str(out)])
    assert W.main() == 0
    for b, u in enumerate(todo):
        p = pd.read_parquet(out / f"pages_{b:03d}.parquet"); assert sorted(p.key) == [k for k in u["keys"] if k in wide] and not p.error.astype(bool).any()
        w = pd.read_parquet(out / f"words_{b:03d}.parquet"); assert len(w) == len(p)
        scale = {round(int(t.split("x")[0]) / wide[k], 1) for k, t in zip(w.key, w.text)}; assert len(scale) <= 1          # each page's own picture, not its neighbour's


def test_a_bundle_that_is_not_the_released_one_stops_the_job(job, monkeypatch):
    tmp, *_ = job; f = tmp / "rel" / "shard_003.tar"; f.write_bytes(f.read_bytes() + b"x")
    monkeypatch.setattr(sys, "argv", ["x", "--plan", str(tmp / "plan.json"), "--job", "7", "--repo", "r", "--procs", "2", "--spec", "echo:raw", "--out", str(tmp / "out")])
    with pytest.raises(AssertionError, match="shard_003"):
        W.main()


def test_a_page_on_its_side_is_turned_even_when_its_words_are_known():
    """the line reader knows words that stand on end, so the page looked fine and its lines came out as columns (12-29)"""
    import numpy as np
    words = "kick pass yards left tackle right end punt first down good quarter" .split()
    up = [[(10., 30. * i, 400., 30. * i + 20, " ".join(words[i % 6:i % 6 + 3]), 99.)] for i in range(20)]
    side = [[(30. * i, 10., 30. * i + 20, 400., " ".join(words[i % 6:i % 6 + 3]), 99.)] for i in range(20)]
    junk = [[(10., 30. * i, 400., 30. * i + 20, "zxqwv", 40.)] for i in range(20)]
    im = np.zeros((40, 30), np.uint8); im[0, 0] = 9                                    # the dark corner shows which way the page was turned

    def reader(right):
        def rd(a):
            if a.shape == (40, 30):
                return side if a[0, 0] else junk
            return up if (a[0, -1] == 9) == right else junk                            # turned clockwise the corner is top right
        return rd
    assert W.lying(side) and not W.lying(up)
    assert W.read_turned(reader(True), im) == (up, 90) and W.read_turned(reader(False), im) == (up, 270)
    assert W.read_turned(lambda a: up, im) == (up, 0)
    assert W.read_turned(lambda a: side if a.shape == (40, 30) else junk, im) == (side, 0)   # no better way up: the first reading stays
