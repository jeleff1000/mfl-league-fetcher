"""Where on a newspaper page the statistics tables stand, so that a reader is shown only those pieces.

Free text recognition finds a table; it does not read it: tesseract gets about half the digits right. Pilot 2026-12-27:
the cut-outs of 7 pages, read blind, gave the same 235 of 235 numbers as whole pages at about a fifth of the reading cost.

  python newspaper_tables.py find --plan shard_00.json.gz --out out [--minutes 120] [--threads 4]     on Actions; keeps
      only places and the few words that mark a table (tables.jsonl.gz), throws page and text away. Needs newspaper_sections.py beside it.
  py -3.12 scripts/newspaper_tables.py plan --out DIR [--shards 6]      1932-38 games without team totals: every page we know of
  py -3.12 scripts/newspaper_tables.py cut RESULTS_DIR --out DIR        the pieces, as pictures to read
  py -3.12 scripts/newspaper_tables.py deliver DIR [--readers s1 --name second.csv]   readings (DIR/reads/<reader>/g*.json) -> one row per number, tied to its game
  py -3.12 scripts/newspaper_tables.py check DIR       pictures mixed up? same as the second reading? same as PFR?
  py -3.12 scripts/newspaper_tables.py loc --out DIR   Library of Congress pages, on this PC only: tables.jsonl from its word layouts, no pictures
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


def broken_lines(lines, box):
    """Sentences with team totals that run over a line end ("made 12 first / downs to"), from a page's lines in reading order."""
    out, text = [], [" ".join(q[4] for q in ws) for ws in lines]
    for k in range(len(lines) - 1):
        a, b, under = text[k], text[k + 1], lines[k] + lines[k + 1]
        side = min(max(q[0] + q[2] for q in x) for x in (lines[k], lines[k + 1])) > max(min(q[0] for q in x) for x in (lines[k], lines[k + 1]))  # one stands under the other
        both = re.sub(r"[-¬]\s*$", "", a) + ("" if re.search(r"[-¬]\s*$", a) else " ") + b
        m = re.search(r"first\W+downs", both, re.I)
        if side and m and PROSE.search(both) and not STREAK.search(both) and not PROSE.search(a) and not PROSE.search(b):
            out.append([*box(under), both[max(0, m.start() - 40):m.end() + 25], ("prose",)])
    return out


def archive_hits(url, n):
    """The same from the archive's own reading of the issue: poor letters, but every word has its place."""
    page = re.split(r'(?=<div class="ocr_page")', gzip.decompress(S.get(url, 90)).decode("utf-8", "replace"))[n + 1]
    w, h = map(int, re.search(r"bbox \d+ \d+ (\d+) (\d+)", page).groups())
    out, lines = [], []
    for line in re.split(r'(?=<span class="ocr_)', page)[1:]:
        ws = []
        for x in line.split('class="ocrx_word"')[1:]:
            b, t = re.search(r"bbox (\d+) (\d+) (\d+) (\d+)", x), html.unescape("".join(re.findall(r'class="ocrx_cinfo"[^>]*>([^<]*)<', x))).strip()
            if b and t:
                x0, y0, x1, y1 = map(int, b.groups())
                ws.append([x0, y0, x1 - x0, y1 - y0, t])
        if ws:
            out += line_hits(ws, boxer(0, 0, w, h))
            lines.append(ws)
    return out + broken_lines(lines, boxer(0, 0, w, h))


def paced(url):
    """A file of the Library of Congress, inside its published limit (this machine only)."""
    with S._lock:
        at = S._next["tile"] = max(time.time(), S._next.get("tile", 0) + S.PACE["tile"])
    time.sleep(max(0, at - time.time()))
    return S.get(url, 90)


def loc_hits(xml):
    """(width, height, hits) from the Library of Congress's word layout of a page (ALTO)."""
    t = xml.decode("utf-8", "replace")
    at = lambda k, x: float(re.search(rf'\b{k}="(-?[\d.]+)"', x)[1])
    head = re.search(r"<Page\b[^>]*>", t)[0]
    w, h, out, lines = at("WIDTH", head), at("HEIGHT", head), [], []
    for line in re.split(r"<TextLine\b", t)[1:]:
        ws = [[at("HPOS", x), at("VPOS", x), at("WIDTH", x), at("HEIGHT", x), html.unescape(re.search(r'\bCONTENT="([^"]*)"', x)[1])] for x in re.findall(r"<String\b[^>]*>", line)
              if all(f' {k}="' in x for k in ("HPOS", "VPOS", "WIDTH", "HEIGHT", "CONTENT"))]
        if ws:
            out += line_hits(ws, boxer(0, 0, w, h)); lines.append(ws)
    return w, h, out + broken_lines(lines, boxer(0, 0, w, h))


def cmd_loc(a):
    """Library of Congress pages of games without team totals: where the tables and sentences stand, from its own word layout. No pictures fetched."""
    c, out = ledger(), Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    want = c.execute(f"""with have as (select boxscore_id id from read_parquet('{TOTALS}') where season < 1950 and stat = 'First Downs'
            and regexp_matches(coalesce(vis_stat, '') || coalesce(home_stat, ''), '[1-9]') group by 1)
        select distinct s.issue_id, s.page, i.issue_date::text from section s join game g using (game_id) join issue i using (issue_id)
        where g.season between ? and ? and g.game_id not in (select id from have) and i.source = 'Library of Congress' order by 3, 1, 2""", a.seasons).fetchall()
    sf = out / "segments.json"  # {day: {issue|page: where its files are}}, kept as we go
    seg = json.loads(sf.read_text()) if sf.exists() else {}
    days = [d for d in sorted({d for _, _, d in want}) if d not in seg][:a.days]

    def day(d):
        got, sp = {}, 1
        while True:
            j = S.loc("https://www.loc.gov/newspapers/?" + urllib.parse.urlencode({"q": "football touchdown", "dates": d, "dl": "page", "fo": "json", "c": 100, "sp": sp, "at": "results,pagination"}), 90)
            for r in j["results"]:
                m = re.search(r"/resource/(\w+)/(\d{4}-\d\d-\d\d)/ed-(\d+)/\?sp=(\d+)", r["id"])
                u = re.search(r"segment=([^&]+)", str(r.get("word_coordinates_url")))
                if m and u:
                    got[f"loc:{m[1]}:{d}" + (f":{m[3]}" if m[3] != "1" else "") + f"|{int(m[4]) - 1}"] = urllib.parse.unquote(u[1])
            if not (j.get("pagination") or {}).get("next") or sp >= 5:
                return d, got
            sp += 1

    t0 = time.time()
    with cf.ThreadPoolExecutor(4) as ex:
        for k, f in enumerate(cf.as_completed([ex.submit(day, d) for d in days]), 1):
            try:
                d, got = f.result(); seg[d] = got; sf.write_text(json.dumps(seg))
            except OSError as e:
                print("  day failed:", repr(e)[:150], flush=True)
            if k % 10 == 0:
                print(k, "of", len(days), f"days, {time.time() - t0:.0f}s", flush=True)
    log = out / "tables.jsonl"
    done = {json.loads(x)[0] for x in log.read_text(encoding="utf-8").splitlines()} if log.exists() else set()
    todo = [(f"{i}|{n}", seg.get(d, {}).get(f"{i}|{n}")) for i, n, d in want if f"{i}|{n}" not in done]
    print(len(want), "pages wanted,", sum(not s for _, s in todo), "not in the day lists,", sum(bool(s) for _, s in todo), "to fetch", flush=True)

    def page(k, s):
        w, h, own = loc_hits(paced("https://tile.loc.gov/storage-services" + s))
        return [k, w, h, tables(own), None, own, []]

    n = [0, 0]
    with cf.ThreadPoolExecutor(4) as ex, open(log, "a", encoding="utf-8") as fh:
        jobs = {ex.submit(page, k, s): k for k, s in todo if s}
        for f in cf.as_completed(jobs):
            try:
                x = f.result(); fh.write(json.dumps(x) + "\n"); fh.flush(); n = [n[0] + 1, n[1] + bool(x[3])]
            except (OSError, TypeError, ValueError) as e:
                print("  page failed:", jobs[f], repr(e)[:150], flush=True)
            if n[0] % 50 == 0:
                print(n[0], "pages,", n[1], f"with something, {time.time() - t0:.0f}s", flush=True)
    print("done:", *n, f"{time.time() - t0:.0f}s")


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
        prose += [b for b in H if b[5][0] == "prose" and ("downs" in b[4].lower() or "statistic" not in b[4].lower())]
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
                if not p.get("url"):
                    return [p["key"], None, None, [], repr(e)[:150], [], []]
            if not p.get("url"):  # the archive's word layout alone: one small file, no picture (it found 85% of batch 1 by itself)
                return [p["key"], None, None, tables(own), None, own, []]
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
    if a.words_only:
        plan = [{k: v for k, v in p.items() if k != "url"} for p in plan]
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


def clubs_named(im, games):
    """(games with both clubs named, games with one) in the piece: most tables are college or high school games."""
    buf = io.BytesIO()
    im.save(buf, "PNG")
    try:
        r = subprocess.run([S.TESSERACT, "-", "-", "--psm", "4", "-l", "eng"], input=buf.getvalue(), capture_output=True, timeout=60, env={**os.environ, "OMP_THREAD_LIMIT": "1"})
    except subprocess.TimeoutExpired:
        return [], []
    t = r.stdout.decode("utf-8", "replace").lower()
    n = {g: sum(bool(rx.search(t)) for _, rx in S._names(pair)) for g, pair in games}
    return [g for g in n if n[g] == 2], [g for g in n if n[g] == 1]


def cmd_cut(a):
    """Pieces as pictures + pieces.jsonl: file, page, place, table lines, sample, pro games with both clubs named, with one."""
    from PIL import Image
    c, out = ledger(), Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    src = {i: (z, b) for i, z, b in c.execute("select issue_id, zip, base from issue where source = 'Internet Archive'").fetchall()}
    games = {}
    for i, g, t in c.execute("select issue_id, game_id, teams from issue_day join game using (game_date)").fetchall():
        games.setdefault(i, []).append((g, t))
    log = out / "pieces.jsonl"
    done = {json.loads(x)["file"] for x in log.read_text(encoding="utf-8").splitlines()} if log.exists() else set()
    todo = []
    for key, _w, _h, T, *_ in results(a.results).values():
        iid, page = key.rsplit("|", 1)
        for k, t in enumerate(T[:8], 1):
            f = f"{re.sub(r'[^A-Za-z0-9-]+', '_', iid)}_p{page}_{k}.png"
            if f not in done and (not a.only or key in a.only):
                todo.append((f, key, iid, int(page), t))

    def one(j):
        f, key, iid, page, t = j
        x0, y0, x1, y1 = t[:4]
        box = f"pct:{100 * x0:.2f},{100 * y0:.2f},{100 * (x1 - x0):.2f},{100 * (y1 - y0):.2f}"  # parts of the page: the archive may send a page smaller than it is
        im = Image.open(io.BytesIO(S.get(S.page_url(iid, *src[iid], page, region=box), 90))).convert("L")
        z = min(1000 / im.width, 1500 / im.height)
        im = im.resize((int(im.width * z), int(im.height * z)), Image.LANCZOS)
        im.save(out / f)
        both, single = clubs_named(im, games.get(iid, []))
        return {"file": f, "key": key, "place": t[:4], "lines": t[4], "sample": t[5], "both": both, "one": single}

    n = 0
    with cf.ThreadPoolExecutor(a.threads) as ex, open(log, "a", encoding="utf-8") as fh:
        for r in cf.as_completed([ex.submit(one, j) for j in todo]):
            try:
                fh.write(json.dumps(r.result()) + "\n"); fh.flush()
                n += 1
            except OSError as e:
                print("failed:", repr(e)[:150], flush=True)
            if n % 50 == 0:
                print(n, "of", len(todo), flush=True)
    print(n, "of", len(todo), "pieces ->", out)


EXTRA = {"PIT": "bucs?|buccos?|corsairs|steel", "BKN": "brooks|flatbush|bklyn", "GNB": "green ?bay|wisconsin", "NYG": "new yorkers?|gothams?|n\\.? ?y\\b", "CHI": "bruins?", "DET": "detroiters?", "PHI": "quakers?|philadelphians?|birds",
         "BOS": "bostons?|bostonians?", "PRT": "ohioans?", "WAS": "skins|wash", "STL": "gunners?", "RAM": "clevelands?"}


def stat_of(label):
    """Our name for a printed label, or None when the paper's words do not settle what was counted."""
    t = re.sub(r"[^a-z ]", " ", label.lower().replace("'", "")); t = re.sub(r"\s+", " ", re.sub(r"\byds?\b|\byardage\b|\byard\b", "yards", t)).strip()
    has = lambda rx: re.search(rx, t) is not None
    if has(r"first (?:downs?|wons)"):
        kinds = [k for k, rx in (("pass", r"pass|aerial|air"), ("rush", r"rush|scrimmage|running|ground"), ("penalty", r"penalt")) if has(rx)]
        return "first_downs" + ("_" + kinds[0] if len(kinds) == 1 else "") if len(kinds) < 2 else None
    if has(r"touchdown|points?|score|field goal|safet|place kick|extra"):
        return None
    if has(r"intercept|\bint\b|inter |int c|runback"):
        if has(r"yards|run ?back|runback|gained"):
            return "int_ret_yds" if has(r"int") else None
        return "int_thrown" if has(r"own|had|against") and not has(r"by") else "int_made" if has(r"\bby\b|oppo?|other club") else None  # bare "passes intercepted" goes both ways
    if has(r"lateral"):
        return None
    if has(r"penal"):
        return None if has(r"scri?m|passes") else "penalty_yds" if has(r"yards|lost") else "penalties"
    if has(r"fumble"):
        return "fumbles_lost" if has(r"lost") else "fumbles_recovered_own" if has(r"own") else "fumbles_recovered_opp" if has(r"oppo?") else None if has(r"recover") else "fumbles"
    if has(r"downs"):
        return None
    if has(r"\bav") and has(r"distance|length") and not has(r"kick ?off|return|run"):
        return "punt_avg" if has(r"punt|kick|scrimmage") else None
    if has(r"kick ?offs?"):
        r = "kickoff_ret" if has(r"return") else "kickoff"
        return r + ("_avg" if has(r"av") else "_yds" if has(r"yards") else "s" if r == "kickoff" else "s")
    if has(r"kicks? return|run ?back") and not has(r"punt"):
        return "all_kick_ret_yds" if has(r"kicks") and has(r"yards") else None
    if has(r"punt|kicks"):
        if has(r"return|run back"):
            return "punt_ret_avg" if has(r"av") else "punt_ret_yds" if has(r"yards") else "punt_rets"
        return "punt_avg" if has(r"av") else "punt_yds" if has(r"yards") else "punts"
    if has(r"pass|forward|aerial|\bair\b"):
        if has(r"scri?m"):
            return None if has(r"lost") else "total_yds"
        if has(r"incomplet|failed"):
            return "pass_inc"
        if has(r"yards|gain"):
            return "pass_yds_lost" if has(r"lost") else "pass_yds"
        return "pass_cmp" if has(r"complet") else "pass_att"
    if has(r"plays") and has(r"number"):
        return "plays"
    if has(r"scrim"):
        return "scrimmage_yds_lost" if has(r"lost") else "scrimmage_yds_net" if has(r"net") else "scrimmage_yds"  # rushing in most papers, all yards in some: graded apart
    if has(r"carrying (?:the )?ball"):
        return "all_carry_yds" if has(r"net") else None  # the Pittsburgh table: runs and kick returns together, never rushing alone
    if has(r"rush|ground|running|carr"):
        return "rush_yds" if has(r"yards|gain|net") else "rush_att"
    if has(r"total|aggregate|advance") and has(r"yards|gain|advance"):
        return "total_yds"
    return None


def named_rows(team):
    """[(row, our stat)]: "Average distance" under "Number kicks" is the punting average, "Penalties 30 20" is yards."""
    out, last = [], None
    for q in team:
        st = stat_of(q[0]); v = [x for x in map(number, q[1:3]) if x is not None]
        if st is None and last == "punts" and re.match(r"\W*av\w*\W+(?:distance|length)\W*$", q[0], re.I):
            st = "punt_avg"
        if st == "penalties" and q[3] == "table" and v and max(v) >= 15 and not any(x % 5 for x in v):
            st = "penalty_yds"
        out.append((q, st)); last = st
    return out


def readings(d, which):
    """(reader, piece's reading), with the pairs a reader filed under each other's number put right (swapped.json, found by check)."""
    sw = {(r, a): b for r, x, y in (json.load(open(d / "swapped.json")) if (d / "swapped.json").exists() else []) for a, b in ((x, y), (y, x))}
    for f in sorted((d / "reads").glob(which + "/g*.json")):
        for p in json.load(open(f, encoding="utf-8")):
            yield f, {**p, "id": sw.get((f.parent.name, p["id"]), p["id"])}


def number(v):
    t = re.sub(r"\s*yards?\.?$", "", str(v or "").strip()).replace("½", " 1/2").replace(",", "")
    m = re.fullmatch(r"(-?\d+)(?:\s+(\d)/(\d))?|(-?\d*\.\d+)", t)
    return None if not m else float(m[4]) if m[4] else int(m[1]) + int(m[2]) / int(m[3]) if m[2] else int(m[1])


def code_of(text, pair):
    """Which club of the game this name is; nothing when it fits both or neither (Chicago in Bears-Cardinals)."""
    t = str(text or "").lower()
    hit = [k for k, (_, rx) in zip(pair, S._names("-".join(pair))) if rx.search(t) or re.search(rf"\b(?:{EXTRA.get(k, '$^')})\b", t)]
    return hit[0] if len(hit) == 1 else None


def lost_name(text, pair):
    """No name was readable, or one that fits both clubs; another club's name is not a lost name."""
    return not re.search(r"[A-Za-z]{3}", str(text or "")) or all(rx.search(str(text).lower()) for _, rx in S._names("-".join(pair)))


def cmd_deliver(a):
    """Readings -> one row per game, club or player, stat: number, how printed, and what vouches for it."""
    c, d = ledger(), Path(a.dir)
    meta = {m["id"]: m for m in map(json.loads, open(d / "map.jsonl", encoding="utf-8"))}
    G = {r[0]: r[1:] for r in c.execute("select game_id, season, game_date, teams, points from game where season between 1920 and 1950").fetchall()}
    near = {}
    for i, g in c.execute("select issue_id, game_id from issue_day join game using (game_date)").fetchall():
        near.setdefault(i, []).append(g)
    paper = dict(c.execute("select issue_id, paper from issue").fetchall())
    idate = dict(c.execute("select issue_id, issue_date from issue").fetchall())
    out, lost = [], []
    for f, p in readings(d, a.readers):
        m = meta[p["id"]]; iid, page = m["key"].rsplit("|", 1)
        for g in p["games"]:
            rows = [r for r in g["team"] + g["players"]]
            if not rows:
                continue
            sc = sorted(map(int, re.findall(r"\d+", g.get("score") or ""))) if len(re.findall(r"\d+", g.get("score") or "")) == 2 else None
            day = near.get(iid, [])
            week = [x for x, v in G.items() if idate.get(iid) and 0 < (idate[iid] - v[1]).days <= 8]
            fit = []
            for pool, far in ((day, 0), (week, 1)):
                for x in pool:
                    pair = G[x][2].split("-")
                    ca, cb = code_of(g["club_a"], pair), code_of(g["club_b"], pair)
                    ok = sc == sorted(G[x][3]) if sc and G[x][3] else None
                    if ca and cb and ca != cb:
                        fit.append((far, 0 if ok else 1 if ok is None else 2, x, ca, cb, ok))
                    elif (ca or cb) and not (ca and cb) and lost_name(g["club_b"] if ca else g["club_a"], pair) and (ok or x in m["both"] or not far and sum((ca or cb) in G[y][2].split("-") for y in day) == 1):  # one name lost: the score, both names in the piece, or the club's only game that day stands in
                        o = [k for k in pair if k != (ca or cb)][0]
                        fit.append((far, 3 if ok else 4, x, ca or o, cb or o, ok))
                if fit:
                    break
            fit = [z for z in fit if z[5] is not False and not (z[0] and not z[5])]  # another score, or an older game without its score: not this game
            best = [z for z in fit if z[:2] == min(fit)[:2]] if fit else []
            if len({z[2] for z in best}) != 1:
                lost.append((p["id"], m["key"], g["club_a"], g["club_b"], g.get("score"), "several games fit" if best else "no game fits", len(rows)))
                continue
            _, how_match, gid, ca, cb, ok = best[0]
            named = how_match < 3
            base = dict(game_id=gid, season=G[gid][0], paper=paper.get(iid), page=m["key"], place=m["place"], piece=p["id"], reader=f.parent.name, score_agrees=ok, clubs_both_named=named)
            for r, st in named_rows(g["team"]):
                for v, club, other in ((r[1], ca, g["club_a"]), (r[2], cb, g["club_b"])):
                    if v not in ("", None):
                        known_club = code_of(other, G[gid][2].split("-")) is not None
                        out.append({**base, "club": club, "player": None, "stat": st, "printed_label": r[0], "value": number(v), "printed": str(v), "how": r[3], "scope": r[4], "sure": bool(r[5]) and known_club, "words": r[6] if len(r) > 6 else ""})
            for r in g["players"]:
                out.append({**base, "club": code_of(r[1], G[gid][2].split("-")), "player": r[0], "stat": stat_of(r[2]) or r[2], "printed_label": r[2], "value": number(r[3]), "printed": str(r[3]), "how": "player line", "scope": r[4], "sure": bool(r[5]), "words": r[6] if len(r) > 6 else ""})
    bad = json.load(open(d / "problems.json", encoding="utf-8")) if (d / "problems.json").exists() else {}  # piece: what is wrong with it, found while checking
    out = [{**r, "whole_game": r["scope"] == "game", "sure": r["sure"] and r["piece"] not in bad, "problem": bad.get(r["piece"], "")} for r in out]
    with open(d / a.name, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, list(out[0])); w.writeheader(); w.writerows(out)
    print(len(out), "numbers,", len({r["game_id"] for r in out}), "games ->", d / a.name)
    print(len(lost), "readings not tied to a game"); [print("  ", *x, sep=" | ") for x in lost]
    un = {}
    for r in out:
        if r["stat"] is None: un[r["printed_label"]] = un.get(r["printed_label"], 0) + 1
    print("labels left without our name:", sorted(un.items(), key=lambda x: -x[1]))


def cmd_check(a):
    """Are the readings right? Against the other pictures (numbers mixed up), a second blind reading, and PFR where it has the total."""
    import collections, itertools
    d, c = Path(a.dir), ledger()
    tx, tok = d / "pics_text.json", lambda t: set(re.findall(r"[a-z]{4,}|\d+", t.lower()))
    if not tx.exists():
        ocr = lambda f: (f.stem, subprocess.run([S.TESSERACT, str(f), "-", "--psm", "4", "-l", "eng"], capture_output=True, timeout=60, env={**os.environ, "OMP_THREAD_LIMIT": "1"}).stdout.decode("utf-8", "replace"))
        with cf.ThreadPoolExecutor(6) as ex:
            tx.write_text(json.dumps(dict(ex.map(ocr, sorted((d / "pics").glob("*.png"))))), encoding="utf-8")
    W = {i: tok(t) for i, t in json.loads(tx.read_text(encoding="utf-8")).items()}
    df = collections.Counter(x for w in W.values() for x in w)
    group = collections.defaultdict(dict)
    for f, p in readings(d, "*"):
        group[f][p["id"]] = tok(json.dumps([p["games"], p.get("skipped"), p.get("trouble")]))
    for f, t in group.items():
        fit = lambda x, y: sum(1 / df[w] for w in t[x] if w in W[y])
        for x, y in itertools.combinations(t, 2):
            if fit(x, y) + fit(y, x) > 2 * (fit(x, x) + fit(y, y)):
                print("fits better the other way round, look:", f.parent.name, x, y)
    A, B = (list(csv.DictReader(open(d / n, encoding="utf-8"))) if (d / n).exists() else [] for n in ("delivery.csv", "second.csv"))
    va, vb = ({}, {})
    for rows, o in ((A, va), (B, vb)):
        for r in rows:
            if r["value"]:
                o.setdefault((r["piece"], r["club"], r["player"], r["stat"] or r["printed_label"].lower()), []).append((r["value"], r["sure"] == "True"))
    n = collections.Counter(("same" if {v for v, _ in va[k]} & {v for v, _ in vb[k]} else "different", "both sure" if va[k][0][1] and vb[k][0][1] else "a doubt marked") for k in va.keys() & vb.keys())
    print("second reading:", dict(n))
    teams = dict(c.execute("select game_id, teams from game").fetchall())
    F = {"First Downs": ["first_downs"], "Rush-Yds-TDs": ["rush_att", "rush_yds", None], "Cmp-Att-Yd-TD-INT": ["pass_cmp", "pass_att", "pass_yds", None, "int_thrown"], "Total Yards": ["total_yds"], "Penalty Yds": ["penalty_yds"], "Penalties-Yards": ["penalties", "penalty_yds"]}
    K = {}
    for g, home, st, v, h in c.execute(f"select boxscore_id, upper(home_stathead_id), stat, vis_stat, home_stat from read_parquet('{TOTALS}') where season between 1932 and 1950").fetchall():
        pair = teams.get(g, "-").split("-")  # alphabetical, not visitor first
        at = [k for k in pair if k in {"GUN": ["STL"], "WAS": ["WAS", "BOS"], "DET": ["DET", "PRT"], "BYK": ["BYK", "BOS"], "RED": ["CIN"]}.get(home, [home])]
        for club, x in ((at[0], h), (next(k for k in pair if k != at[0]), v)) if len(at) == 1 and st in F else ():
            q = re.findall(r"-?\d+", re.sub(r"(?<=\d)-", " ", x or ""))
            K.update({(g, club, m): int(y) for m, y in zip(F[st], q) if m and len(q) == len(F[st])})
    res = collections.defaultdict(collections.Counter)
    for r in A:
        k = K.get((r["game_id"], r["club"], r["stat"]))
        if k and r["value"] and r["scope"] == "game" and not r["player"]:
            e = abs(float(r["value"]) - k)
            res[r["stat"]]["equal" if e < 1 else "within 10%" if e <= max(1, .1 * abs(k)) else "further off"] += 1
    print("against PFR's team totals (its zeros of 1932 are blanks):"); [print("  ", k, dict(v)) for k, v in sorted(res.items())]


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(required=True)
    p = sub.add_parser("find"); p.set_defaults(fn=cmd_find); p.add_argument("--plan", required=True); p.add_argument("--out", required=True)
    p.add_argument("--minutes", type=float, default=120); p.add_argument("--threads", type=int, default=4)
    p = sub.add_parser("plan"); p.set_defaults(fn=cmd_plan); p.add_argument("--out", required=True); p.add_argument("--shards", type=int, default=6)
    p.add_argument("--seasons", type=int, nargs=2, default=[1932, 1938]); p.add_argument("--limit", type=int); p.add_argument("--add", help="json list of further pages"); p.add_argument("--words-only", action="store_true", help="no pictures: search the archive's word layouts")
    p = sub.add_parser("cut"); p.set_defaults(fn=cmd_cut); p.add_argument("results"); p.add_argument("--out", required=True); p.add_argument("--only", nargs="*"); p.add_argument("--threads", type=int, default=3)
    p = sub.add_parser("deliver"); p.set_defaults(fn=cmd_deliver); p.add_argument("dir"); p.add_argument("--readers", default="r*"); p.add_argument("--name", default="delivery.csv")
    p = sub.add_parser("check"); p.set_defaults(fn=cmd_check); p.add_argument("dir")
    p = sub.add_parser("loc"); p.set_defaults(fn=cmd_loc); p.add_argument("--out", required=True); p.add_argument("--seasons", type=int, nargs=2, default=[1932, 1938]); p.add_argument("--days", type=int)
    a = ap.parse_args()
    a.fn(a)
