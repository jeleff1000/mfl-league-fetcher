"""Where on a newspaper page the statistics tables stand, so that a reader is shown only those pieces.

Free text recognition finds a table; it does not read it: tesseract gets about half the digits right. Pilot 2026-12-27:
the cut-outs of 7 pages, read blind, gave the same 235 of 235 numbers as whole pages at about a fifth of the reading cost.

  python newspaper_tables.py find --plan shard_00.json.gz --out out [--minutes 120] [--threads 4]     on Actions; keeps
      only places and the few words that mark a table (tables.jsonl.gz), throws page and text away. Needs newspaper_sections.py beside it.
  py -3.12 scripts/newspaper_tables.py plan --out DIR [--shards 6]      1932-38 games without team totals: every page we know of
  py -3.12 scripts/newspaper_tables.py cut RESULTS_DIR --out DIR        the pieces, as pictures to read
plan: [{"key": "issue|page", "url": full-size picture, "words": the archive's word positions of the issue}, ...]"""
import argparse, concurrent.futures as cf, csv, difflib, functools, gzip, hashlib, html, io, json, os, re, subprocess, sys, time, urllib.parse
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import newspaper_sections as S

TILES, LAP = (4, 3), (.07, .03)  # overlap as parts of the page: a table on a seam must stand whole in one tile
WORDS = "first downs yards gained rushing passing passes forward attempted completed incomplete intercepted interceptions penalties penalty penalized lateral laterals punts punting average distance kicks kickoffs returned fumbles recovered opponents statistics scrimmage lost total".split()
STEM = {w: re.sub(r"(ing|ed|es|s|ions?|ized|y)$", "", w) for w in WORDS}


@functools.lru_cache(200000)
def word(t):
    """The table word this is, allowing for misread letters ("Verward", "pematties"), or None."""
    t = re.sub(r"[^a-z]", "", t.lower())
    if len(t) < 4:
        return None
    if t in STEM:
        return STEM[t]
    m = difflib.get_close_matches(t, WORDS, 1, .74)
    return STEM[m[0]] if m else None


NUM = r"(?:\d+|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|(?:thir|four|fif|six|seven|eigh|nine)teen|twenty)"
PROSE = re.compile(rf"\b{NUM}\W+(?:\w+\W+)?first\W+downs|first\W+downs\W+(?:\w+\W+){{0,3}}{NUM}\b|(?:in|of)\W+first\W+downs|statistics", re.I)  # "made 19 first downs to Brooklyn's 10"


HEAD = re.compile(r"^\W*(?:\w+\W+){0,2}statistics\W*(?:of\W+(?:the\W+)?game\W*)?$|statistics\W+of\W+(?:the\W+)?game", re.I)
STREAK = re.compile(r"first\W+downs\W+(?:in\W+(?:a\W+row|succession|three|four|five)|on\W+(?:successive|consecutive))|(?:straight|successive|consecutive)\W+first\W+downs", re.I)


def line_hits(ws, box):
    """What one line of words ([left, top, width, height, text]) says: heading, sentence with team totals, table lines."""
    s, out = " ".join(q[4] for q in ws), []
    m = HEAD.search(s)
    if m and (m[0].lower().count(" ") or len(ws) <= 4):
        a = len(s[:m.start()].split())
        out.append([*box(ws[a:a + len(m[0].split())] or ws), m[0][:40], ("head",)])
    elif PROSE.search(s) and not STREAK.search(s):
        out.append([*box(ws), s[:60], ("prose",)])
    return out + [[*box(p), " ".join(q[4] for q in p)[:40], v] for p, v in table_line(ws)]


def boxer(x0, y0, w, h):
    return lambda p: [round((x0 + min(q[0] for q in p)) / w, 4), round((y0 + min(q[1] for q in p)) / h, 4),
                      round((x0 + max(q[0] + q[2] for q in p)) / w, 4), round((y0 + max(q[1] + q[3] for q in p)) / h, 4)]


def archive_hits(url, n):
    """The same from the archive's own reading of the issue: poor letters, but every word has its place."""
    page = re.split(r'(?=<div class="ocr_page")', gzip.decompress(S.get(url, 90)).decode("utf-8", "replace"))[n + 1]
    w, h = map(int, re.search(r"bbox \d+ \d+ (\d+) (\d+)", page).groups())
    out = []
    for line in re.split(r'(?=<span class="ocr_)', page)[1:]:
        ws = []
        for x in line.split('class="ocrx_word"')[1:]:
            b, t = re.search(r"bbox (\d+) (\d+) (\d+) (\d+)", x), html.unescape("".join(re.findall(r'class="ocrx_cinfo"[^>]*>([^<]*)<', x))).strip()
            if b and t:
                x0, y0, x1, y1 = map(int, b.groups())
                ws.append([x0, y0, x1 - x0, y1 - y0, t])
        if ws:
            out += line_hits(ws, boxer(0, 0, w, h))
    return out


def table_line(ws):
    """The words of a line that make it a table line: two different table words close together, few other words between."""
    known = [(k, word(q[4])) for k, q in enumerate(ws)]
    known = [(k, v) for k, v in known if v]
    runs, run = [], []
    for k, v in known:
        if run and k - run[-1][0] > 3:
            runs.append(run); run = []
        run.append((k, v))
    runs.append(run)
    for r in runs:
        v = {x for _, x in r}
        if len(v) >= 2:
            a, b = r[0][0], r[-1][0]
            around = " ".join(q[4] for q in ws[max(0, a - 2):b + 3])
            if re.search(r"\d|\.\.|__|--", around) or "statistic" in v:
                yield ws[a:b + 1], tuple(sorted(v))


def hits(im):
    """[x0, y0, x1, y1 (parts of the page), words] of every table-like wording on the page picture."""
    from PIL import Image
    z = 5600 / im.width if im.width < 4500 else min(1, 6400 / im.width)  # type too small or too large is lost
    im = im.resize((int(im.width * z), int(im.height * z)), Image.LANCZOS)
    (w, h), (nx, ny), out = im.size, TILES, []
    for x in range(nx):
        for y in range(ny):
            lx, ly = int(LAP[0] * w), int(LAP[1] * h)
            x0, y0, buf = max(0, x * w // nx - lx), max(0, y * h // ny - ly), io.BytesIO()
            im.crop((x0, y0, min(w, (x + 1) * w // nx + lx), min(h, (y + 1) * h // ny + ly))).save(buf, "PNG")
            try:
                r = subprocess.run([S.TESSERACT, "-", "-", "--psm", "3", "-l", "eng", "tsv"], input=buf.getvalue(), capture_output=True, timeout=90, env={**os.environ, "OMP_THREAD_LIMIT": "1"})
            except subprocess.TimeoutExpired:
                continue
            lines = {}
            for q in csv.DictReader(io.StringIO(r.stdout.decode("utf-8", "replace")), delimiter="\t", quoting=csv.QUOTE_NONE):
                if (q.get("text") or "").strip():
                    lines.setdefault((q["block_num"], q["par_num"], q["line_num"]), []).append([int(q[k]) for k in ("left", "top", "width", "height")] + [q["text"].strip()])
            for ws in lines.values():
                out += line_hits(ws, boxer(x0, y0, w, h))
    return out


def tables(*readings):
    """Places [x0, y0, x1, y1, table lines found, sample]: tables (4 or more lines, or 2 under a heading), then sentences with team totals (0)."""
    found, prose = [], []
    for H in readings:
        G = []
        prose += [b for b in H if b[5][0] == "prose" and "downs" in b[4].lower()]
        for b in sorted((b for b in H if b[5][0] not in ("prose", "head")), key=lambda b: b[1]):
            x = (b[0] + b[2]) / 2
            g = next((g for g in G if abs(x - sum(g[1]) / len(g[1])) < .05 and b[1] - g[0][3] < .02), None)
            if g:
                g[0][:] = [min(g[0][0], b[0]), g[0][1], max(g[0][2], b[2]), max(g[0][3], b[3])]
                g[1].append(x); g[2].append(b)
            else:
                G.append([list(b[:4]), [x], [b]])
        for (x0, y0, x1, y1), _, t in G:
            kinds, vocab = {tuple(k[5]) for k in t}, {v for k in t for v in k[5]}
            if len(kinds) >= 4 and len(vocab) >= 5:  # four different table lines close under each other: prose rarely has them
                c, hw = (x0 + x1) / 2, max((x1 - x0) / 2 + .035, .105)
                found.append([max(0, c - hw), max(0, y0 - .03), min(1, c + hw), min(1, y1 + .045), len(kinds), "; ".join(k[4] for k in t[:4])[:80]])
        for b in H:  # a heading: the column under it, as deep as the longest table seen
            if b[5][0] == "head":
                c, below = (b[0] + b[2]) / 2, [k for k in H if k[5][0] not in ("prose", "head") and b[1] <= k[1] < b[1] + .16 and abs((k[0] + k[2]) / 2 - (b[0] + b[2]) / 2) < .06]
                deep = max([k[3] for k in below], default=b[1] + .1)
                found.append([max(0, c - .105), max(0, b[1] - .012), min(1, c + .105), min(1, max(deep + .045, b[1] + .13)), 1 + len({tuple(k[5]) for k in below}), b[4]])
    out = []
    for t in sorted(found, key=lambda t: -t[4]):  # the same table found twice is cut once
        g = next((g for g in out if min(t[2], g[2]) - max(t[0], g[0]) > .12 and min(t[3], g[3]) - max(t[1], g[1]) > .5 * min(t[3] - t[1], g[3] - g[1])), None)
        if g:
            g[:4] = [min(g[0], t[0]), min(g[1], t[1]), max(g[2], t[2]), max(g[3], t[3])]
        else:
            out.append(t)
    for b in sorted(prose, key=lambda b: b[1]):
        x, y = (b[0] + b[2]) / 2, (b[1] + b[3]) / 2
        if not any(t[0] <= x <= t[2] and t[1] <= y <= t[3] for t in out):  # the paragraph around it, one column wide
            out.append([max(0, x - .09), max(0, y - .035), min(1, x + .09), min(1, y + .05), 0, b[4]])
    return [[round(v, 4) for v in t[:4]] + t[4:] for t in out]


def cmd_find(a):
    from PIL import Image
    Image.MAX_IMAGE_PIXELS = None
    plan, out, t0, n = json.loads(gzip.decompress(Path(a.plan).read_bytes())), Path(a.out), time.time(), [0, 0, 0]
    out.mkdir(parents=True, exist_ok=True)

    def one(p):
        if time.time() - t0 > a.minutes * 60:
            return None
        try:
            own = []
            try:
                own = archive_hits(p["words"], int(p["key"].rsplit("|", 1)[1])) if p.get("words") else []
            except (OSError, ValueError, IndexError, AttributeError, EOFError) as e:
                print(f"  no archive words for {p['key']}: {e!r}"[:200], flush=True)
            im = Image.open(io.BytesIO(S.get(p["url"], 120))).convert("L")
            seen = hits(im)
            return [p["key"], *im.size, tables(own, seen), None, own, seen]
        except (OSError, ValueError) as e:
            return [p["key"], None, None, [], repr(e)[:150], [], []]

    with cf.ThreadPoolExecutor(a.threads) as ex, gzip.open(out / "tables.jsonl.gz", "wt", encoding="utf-8") as f:
        for r in cf.as_completed([ex.submit(one, p) for p in plan]):
            if r.result() is None:
                continue
            f.write(json.dumps(r.result()) + "\n"); f.flush()
            n = [n[0] + 1, n[1] + bool(r.result()[4]), n[2] + bool(r.result()[3])]
            if n[0] % 10 == 0:
                print(f"{n[0]} of {len(plan)} pages, {n[2]} with a table, {n[1]} failed, {time.time() - t0:.0f}s", flush=True)
    print(f"done: {n[0]} of {len(plan)} pages, {n[2]} with a table, {n[1]} failed, {time.time() - t0:.0f}s")
    if n[1] > 5 and n[1] * 2 > n[0]:
        sys.exit("mostly failures")


def ledger():
    import duckdb, newspaper_ledger as L
    c = duckdb.connect(str(L.LEDGER), read_only=True)
    c.execute("set threads=2; set memory_limit='600MB'")
    return c


TOTALS = "D:/league-history-data/nfl/raw/pfr/boxscores/tables/team_stats/_combined.parquet"


def words_url(iid, base):
    return f"https://archive.org/download/{iid}/{urllib.parse.quote(base)}_chocr.html.gz"


def cmd_plan(a):
    c = ledger()
    rows = c.execute(f"""with have as (select boxscore_id id from read_parquet('{TOTALS}') where season < 1950 and stat = 'First Downs'
            and regexp_matches(coalesce(vis_stat, '') || coalesce(home_stat, ''), '[1-9]') group by 1)
        select s.issue_id, s.page, any_value(i.zip), any_value(i.base), max((s.kind = 'team stats')::int) t from section s join game g using (game_id) join issue i using (issue_id)
        where g.season between ? and ? and g.game_id not in (select id from have) and i.source = 'Internet Archive' and coalesce(i.zip, '') <> ''
        group by 1, 2 order by t desc, hash(s.issue_id), s.page""", a.seasons).fetchall()
    plan = [{"key": f"{i}|{n}", "url": S.page_url(i, z, b, n), "words": words_url(i, b)} for i, n, z, b, _ in rows][:a.limit]
    if a.add:
        plan = [p for p in json.loads(Path(a.add).read_text(encoding="utf-8")) if p["key"] not in {q["key"] for q in plan}] + plan
    out, sha = Path(a.out), {}
    out.mkdir(parents=True, exist_ok=True)
    for k in range(a.shards):
        body = gzip.compress(json.dumps(plan[k::a.shards]).encode(), mtime=0)
        (out / f"shard_{k:02d}.json.gz").write_bytes(body)
        sha[f"shard_{k:02d}.json.gz"] = hashlib.sha256(body).hexdigest()
    (out / "plan.json").write_text(json.dumps(sha), encoding="utf-8")
    print(len(plan), "pages,", sum(r[4] for r in rows), "of them already tagged as holding a table;", a.shards, "shards")


def results(d):
    return {r[0]: r for f in sorted(Path(d).rglob("tables.jsonl.gz")) for r in map(json.loads, gzip.open(f, "rt", encoding="utf-8")) if not r[4]}


def cmd_cut(a):
    from PIL import Image
    c, out, n = ledger(), Path(a.out), 0
    out.mkdir(parents=True, exist_ok=True)
    src = {i: (z, b) for i, z, b in c.execute("select issue_id, zip, base from issue where source = 'Internet Archive'").fetchall()}
    for key, w, h, T, *_ in results(a.results).values():
        iid, page = key.rsplit("|", 1)
        for k, (x0, y0, x1, y1, *_r) in enumerate(T[:6], 1):
            f = out / f"{re.sub(r'[^A-Za-z0-9-]+', '_', iid)}_p{page}_{k}.png"
            if f.exists() or (a.only and key not in a.only):
                continue
            box = f"{int(x0 * w)},{int(y0 * h)},{int((x1 - x0) * w)},{int((y1 - y0) * h)}"
            im = Image.open(io.BytesIO(S.get(S.page_url(iid, *src[iid], int(page), region=box), 90))).convert("L")
            z = min(1000 / im.width, 1500 / im.height)
            im.resize((int(im.width * z), int(im.height * z)), Image.LANCZOS).save(f)
            n += 1
            time.sleep(.5)
    print(n, "pieces ->", out)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(required=True)
    p = sub.add_parser("find"); p.set_defaults(fn=cmd_find); p.add_argument("--plan", required=True); p.add_argument("--out", required=True)
    p.add_argument("--minutes", type=float, default=120); p.add_argument("--threads", type=int, default=4)
    p = sub.add_parser("plan"); p.set_defaults(fn=cmd_plan); p.add_argument("--out", required=True); p.add_argument("--shards", type=int, default=6)
    p.add_argument("--seasons", type=int, nargs=2, default=[1932, 1938]); p.add_argument("--limit", type=int); p.add_argument("--add", help="json list of further pages")
    p = sub.add_parser("cut"); p.set_defaults(fn=cmd_cut); p.add_argument("results"); p.add_argument("--out", required=True); p.add_argument("--only", nargs="*")
    a = ap.parse_args()
    a.fn(a)
