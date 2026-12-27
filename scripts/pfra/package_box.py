"""Sealed packages between the laptop and Actions: files + code + instructions go out, results come back (Joe 12-27).

The Actions repo is public, so nothing leaves in the clear: a package is a tar, compressed and encrypted (AES-256-GCM, a
piece at a time; every piece is bound to its place, its package name and whether it is the last one, so a changed, moved,
swapped or cut-off piece fails). The key is a GitHub secret + one file on the laptop. A package that does not open with the
key is not run, so only the key's holder can give the worker something to run.

    package_box.py seal   <folder> <out prefix> <name>     -> <prefix>.000, .001 ... (each under GitHub's 2 GB) + <prefix>.json
    package_box.py open   <prefix> <folder> <name>
    package_box.py run    <folder> <result folder>         worker: runs job.json's command; its log goes INTO the result
key: env PFRA_PACKAGE_KEY (base64), else the file in env PFRA_PACKAGE_KEY_FILE."""
from __future__ import annotations

import base64
import hashlib
import json
import os
import subprocess
import sys
import tarfile
import time
from pathlib import Path

PIECE = 16 * 2**20
PART = 1800 * 2**20


def _key() -> bytes:
    k = os.environ.get("PFRA_PACKAGE_KEY") or Path(os.environ["PFRA_PACKAGE_KEY_FILE"]).read_text()
    k = base64.b64decode(k.strip())
    assert len(k) == 32, "the package key is 32 bytes"
    return k


def _aad(name: str, i: int, last: bool) -> bytes:
    return f"{name}|{i}|{int(last)}".encode()


class _Seal:
    """file-like: what is written comes out encrypted, in parts"""
    def __init__(self, prefix: Path, name: str):
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM
        self.box, self.name, self.prefix = AESGCM(_key()), name, prefix
        self.buf, self.i, self.parts, self.fh, self.size = bytearray(), 0, [], None, 0

    def write(self, b) -> int:
        self.buf += b
        while len(self.buf) > PIECE:
            self._piece(bytes(self.buf[:PIECE]), False); del self.buf[:PIECE]
        return len(b)

    def _piece(self, data: bytes, last: bool) -> None:
        nonce = os.urandom(12)
        out = nonce + self.box.encrypt(nonce, data, _aad(self.name, self.i, last)); self.i += 1
        if self.fh is None or self.size + len(out) + 4 > PART:
            self._end(); p = Path(f"{self.prefix}.{len(self.parts):03d}"); self.parts.append(p); self.fh, self.size = open(p, "wb"), 0
        self.fh.write(len(out).to_bytes(4, "big") + out); self.size += len(out) + 4

    def _end(self) -> None:
        if self.fh:
            self.fh.close(); self.fh = None

    def flush(self) -> None: ...

    closed = False

    def close(self) -> None: ...               # the compressor closes its target; the last piece is ours to write: end()

    def end(self) -> None:
        self._piece(bytes(self.buf), True); self.buf = bytearray(); self._end()


class _Open:
    """file-like: reads the decrypted stream; raises at any piece that does not belong"""
    def __init__(self, parts: list, name: str):
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM
        self.box, self.name, self.parts = AESGCM(_key()), name, list(parts)
        self.i, self.buf, self.done, self.fh, self.closed = 0, b"", False, None, False

    def _raw(self):
        while True:
            if self.fh is None:
                if not self.parts:
                    raise ValueError("package cut off: its last piece is missing")
                self.fh = open(self.parts.pop(0), "rb")
            n = self.fh.read(4)
            if n:
                d = self.fh.read(int.from_bytes(n, "big"))
                return d
            self.fh.close(); self.fh = None

    def read(self, n: int = -1) -> bytes:
        while not self.done and (n < 0 or len(self.buf) < n):
            d = self._raw(); ahead = self.fh.peek(1) if self.fh else b""
            last = not ahead and not self.parts
            self.buf += self.box.decrypt(d[:12], d[12:], _aad(self.name, self.i, last)); self.i += 1; self.done = last
        out, self.buf = (self.buf, b"") if n < 0 else (self.buf[:n], self.buf[n:])
        return out

    def close(self) -> None:
        if self.fh:
            self.fh.close(); self.fh = None


def seal(folder: Path, prefix: Path, name: str) -> dict:
    import pyarrow as pa
    prefix.parent.mkdir(parents=True, exist_ok=True)
    s = _Seal(prefix, name); z = pa.CompressedOutputStream(pa.PythonFile(s, mode="w"), "zstd")
    with tarfile.open(fileobj=z, mode="w|", bufsize=2**20) as t:
        for p in sorted(folder.rglob("*")):
            if p.is_file():
                t.add(p, arcname=p.relative_to(folder).as_posix())
    z.close(); s.end()
    meta = {"name": name, "parts": {}}
    for p in s.parts:
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for b in iter(lambda: f.read(2**22), b""):
                h.update(b)
        meta["parts"][p.name] = {"sha256": h.hexdigest(), "size": p.stat().st_size}
    Path(f"{prefix}.json").write_text(json.dumps(meta))
    return meta


def unseal(prefix: Path, folder: Path, name: str) -> None:
    import pyarrow as pa
    parts = sorted(p for p in prefix.parent.glob(prefix.name + ".*") if p.suffix[1:].isdigit())
    assert parts, f"no package at {prefix}"
    folder.mkdir(parents=True, exist_ok=True)
    o = _Open(parts, name)
    try:
        z = pa.CompressedInputStream(pa.PythonFile(o, mode="r"), "zstd")
        with tarfile.open(fileobj=z, mode="r|", bufsize=2**20) as t:
            t.extractall(folder, filter="data")
        o.read(-1)                                  # to the last piece: a cut-off package fails even if the tar had ended
        assert o.done
    finally:
        o.close()


def run(folder: Path, result: Path) -> int:
    """job.json: {"cmd": [...], "env": {...}, "outputs": [globs]}. Paths are relative to the package folder. The log and
    a non-zero end go into the result too - the public run page shows only the seconds and the exit code."""
    job = json.loads((folder / "job.json").read_text()); result.mkdir(parents=True, exist_ok=True)
    env = {**os.environ, **{k: v.replace("{here}", folder.resolve().as_posix()) for k, v in job.get("env", {}).items()}}
    env.pop("PFRA_PACKAGE_KEY", None); t = time.time()
    with open(result / "log.txt", "w", encoding="utf-8") as f:
        rc = subprocess.run([sys.executable if c == "python" else c for c in job["cmd"]], cwd=folder, env=env, stdout=f, stderr=subprocess.STDOUT).returncode
    for g in job.get("outputs", []) if rc == 0 else []:
        for p in sorted(folder.glob(g)):
            q = result / p.relative_to(folder); q.parent.mkdir(parents=True, exist_ok=True); p.rename(q)
    (result / "done.json").write_text(json.dumps({"rc": rc, "seconds": round(time.time() - t)}))
    print("job ended with", rc, "after", round(time.time() - t), "s", flush=True)
    return rc


if __name__ == "__main__":
    a = sys.argv
    if a[1] == "seal":
        print(json.dumps(seal(Path(a[2]), Path(a[3]), a[4])["parts"]))
    elif a[1] == "open":
        unseal(Path(a[2]), Path(a[3]), a[4])
    elif a[1] == "run":
        run(Path(a[2]), Path(a[3]))                 # a failed job still sends its log home; done.json says so
    else:
        raise SystemExit(__doc__)
