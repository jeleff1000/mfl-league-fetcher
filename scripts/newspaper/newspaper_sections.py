"""Which sections of a newspaper issue carry which pro football game: one row per issue, page, game and kind.

Standard library only (plus Pillow and the tesseract program for --ocr): the same file runs here (newspaper_ledger.py) and as a verbatim copy on GitHub
Actions (mfl-league-fetcher scripts/newspaper/). It reads the Internet Archive's own page text, keeps the
rows and throws the text away. The text only FINDS a section: its digits are unusable, so values are read
from the page image later.

Some pages have no archive text at all, often the photo-heavy sports page (Chicago Tribune 1921-10-24 page 19: both
Chicago games). With --ocr those are read here, in tiles, because whole pages with photos defeat tesseract.

  python newspaper_sections.py --plan shard_00.json.gz --out out [--ocr] [--minutes 100] [--threads 3]
plan: [{"id": issue, "games": [[game id, "CHI-GNB", points, points], ...]}, ...]   (points in team order)
An id "locday:1921-10-24" = every football page of that day in all Library of Congress newspapers (one search, then
the text of each page it returns). Run those from ONE machine: their limits are per address."""
import argparse, bisect, concurrent.futures as cf, gzip, http.client, io, json, os, re, shutil, subprocess, sys, threading, time
import urllib.error, urllib.parse, urllib.request
from pathlib import Path

FINDER = 3  # raise on any change to find(): the ledger then re-reads what an older finder read
UA = {"User-Agent": "Mozilla/5.0 (compatible; research-script/1.0)"}
SLUG_BASE = [(re.compile(r"^per_(gl9scsg3k)-gc_pittsburgh-post-gazette_(.+)$"), r"google-gL9scSG3K_gC-\2")]

CLUB = {  # team code: nicknames, towns (1920s papers mostly print the town)
    "AKR": ("pros", "akron"), "ATL": ("falcons?", "atlanta"), "BAL": ("colts?", "baltimore"), "BCL": ("colts?", "baltimore"),
    "BDA": ("dodgers?", "brooklyn"), "BKN": ("dodgers?|tigers", "brooklyn"), "BOS": ("redskins?|braves|bulldogs|yanks|patriots|pats", "boston"),
    "BRL": ("lions|horsemen", "brooklyn"), "BUF": ("bills|all[- ]americans|bisons|rangers", "buffalo"), "CAN": ("bulldogs?", "canton"),
    "CHH": ("hornets?", "chicago"), "CHI": ("bears?|staleys?", "chicago|decatur"), "CHR": ("rockets?", "chicago"), "CHT": ("tigers?", "chicago"),
    "CIN": ("bengals?|reds|celts", "cincinnati"), "CLE": ("browns|bulldogs|tigers|indians", "cleveland"), "CLI": ("indians", "cleveland"),
    "COL": ("panhandles?|tigers", "columbus"), "CRD": ("cardinals?|cards", "chicago|racine"), "DAL": ("cowboys?", "dallas"), "DAY": ("triangles?", "dayton"),
    "DEN": ("broncos?", "denver"), "DET": ("lions?|panthers?|heralds?|wolverines?", "detroit"), "DTX": ("texans?", "dallas"), "DUL": ("eskimos?|kelleys?", "duluth"),
    "EVN": ("crimson giants", "evansville"), "FRN": ("yellow ?-?jackets?", "frankford|philadelphia"), "GNB": ("packers?|bays", "green bay"),
    "HAM": ("pros", "hammond"), "HOU": ("oilers?", "houston"), "HRT": ("blues", "hartford"), "KAN": ("cowboys?|blues|chiefs?", "kansas city"),
    "KEN": ("maroons", "kenosha"), "LAB": ("buccaneers?", "los angeles|california"), "LAC": ("chargers?", "los angeles"), "LAD": ("dons", "los angeles"),
    "LOU": ("brecks?|colonels", "louisville"), "MIA": ("dolphins?|seahawks?", "miami"), "MIL": ("badgers", "milwaukee"),
    "MIN": ("vikings?|marines|red ?-?jackets?", "minneapolis|minnesota"), "MUN": ("flyers", "muncie"), "NOR": ("saints?", "new orleans"),
    "NWE": ("patriots?|pats", "new england|boston"), "NYB": ("bulldogs?", "new york"), "NYG": ("giants?", "new york"), "NYJ": ("jets?", "new york"),
    "NYT": ("titans?", "new york"), "NYY": ("yankees?|yanks?", "new york"), "OAK": ("raiders?", "oakland"), "OOR": ("indians|oorang", "marion|thorpe"),
    "PHI": ("eagles?|steagles", "philadelphia"), "PIT": ("pirates?|steelers?", "pittsburgh?"), "POT": ("maroons", "pottsville"),
    "PRT": ("spartans?", "portsmouth"), "PRV": ("steam ?-?rollers?", "providence"), "RAC": ("legion|tornado(?:es|s)?", "racine"),
    "RAM": ("rams?", "los angeles|cleveland"), "RCH": ("jeffersons?|jeffs", "rochester"), "RII": ("independents|islanders?", "rock island"),
    "SDG": ("chargers?", "san diego"), "SEA": ("seahawks?", "seattle"), "SFO": ("49ers|forty[- ]?niners|niners", "san francisco"),
    "SIS": ("stapletons?|stapes?", "staten island"), "STL": ("cardinals?|cards|gunners", "st\\.? louis"), "TAM": ("buccaneers?|bucs", "tampa"),
    "TOL": ("maroons", "toledo"), "TON": ("kardex|lumbermen", "tonawanda"), "TOR": ("tornado(?:es|s)?", "orange|newark"), "WAS": ("redskins?|senators", "washington"),
}
CLUB |= {  # clubs outside the league that league clubs played in 1920
    "St. Paul Ideals": ("ideals", "st\\.? paul"), "Wheeling Stogies": ("stogies", "wheeling"), "West Buffalo": ("west buffalos?", "buffalo"),
    "Pitcairn Quakers": ("quakers", "pitcairn"), "Moline Tractors": ("tractors|athletics", "moline"), "All Buffalo": ("all[- ]buffalos?", "buffalo"),
    "Kewanee Walworths": ("walworths?", "kewanee"), "Cleveland Panthers": ("panthers", "cleveland"), "Fort Porter": ("f(?:or)?t\\.? porter", "porter"),
    "Utica K. of C.": ("knights of columbus|k\\.? of c", "utica"), "McKeesport Olympics": ("olympics", "mckeesport"), "Fort Wayne Friars": ("friars", "fort wayne|ft\\.? wayne"),
    "Syracuse Stars": ("stars", "syracuse"), "Logan Squares": ("logan squares?", "chicago"), "Rockford A.C.": ("rockfords?", "rockford"),
    "Tonawanda Lumberjacks": ("lumberjacks?|lumbermen|kardex", "tonawandas?"), "Pullman Thorns": ("thorns?", "pullman"), "Zanesville Mark Grays": ("mark gr[ae]ys?|gr[ae]ys", "zanesville"),
    "Champaign Legion": ("legion", "champaign"), "Thorn Tornadoes": ("thorns?|tornado(?:es|s)?", "chicago"), "Gary Elks": ("elks", "gary"),
    "Lansing Oldsmobiles": ("oldsmobiles?|olds", "lansing"), "Rochester Scalpers": ("scalpers", "rochester"), "Chicago Boosters": ("boosters", "chicago"),
    "Elyria Athletics": ("athletics", "elyria"), "W. & J. All Stars": ("all[- ]stars", "washington (?:and|&) jefferson|w\\.? (?:and|&) j"), "Wagner Pirates": ("wagners?|pirates", "columbus"),
    "Detroit Maroons": ("maroons", "detroit"), "Washington Glee Club": ("glee club", "new haven|washington"), "Union A.A.": ("unions?", "ph(?:o)?enixville|philadelphia"),
    "Richmond A.C.": ("richmonds?", "richmond"), "Chicago Stayms": ("stayms?", "chicago"),
}
FOOTBALL = re.compile(r"touchdowns?|yard line|yards?\b|scrimmage|first downs?|punt|kick(?:ed|off)|pass(?:ed|es)?\b|fumble|plunge|intercept|field goal|line-?up|quarter|period|half\b|tackle|gridiron")
WORTH = ("football", "touchdown", "gridiron", "quarterback", "halfback", "fullback", "punt")  # a page without any of these is skipped
STORY, REACH, NEAR = 12, 1200, 600  # football words that make a story (with both clubs named 3 times: fewer is often a score line beside another game's story); characters each side of a spot; the two teams this close make a spot

KINDS = [  # kind, pattern (lower case text), different labels needed inside 700 characters, how far from the game's spot it may stand
    ("lineup", re.compile(r"(?<![a-z])(?:[lr][ .,]{0,2}(?:[etg]|h(?:[ .,]{0,2}b)?)|[qf][ .,]{0,2}b)(?![a-z])|\b(?:ends?|tackles?|guards?|centers?|(?:quarter|half|full)?backs?) ?[:—–\-]"), 5, 600),
    ("scoring", re.compile(r"score by (?:periods|quarters)|touchdowns? ?[:—–\-]|goals? (?:from|after) (?:touchdowns?|field|placement)[^\n]{0,4}[:—–\-]|points? after touchdowns? ?[:—–\-(]|field goals? ?[:—–\-(]|referee ?[:—–\-,]"), 2, 800),
    ("team stats", re.compile(r"statistics of (?:the )?games?\b|game statistics|(?m:^[^a-z\n]{0,4}(?:the )?statistics[^a-z\n]{0,6}$)"), 1, 1200),  # the scan's text often keeps only the heading
    ("player stats", re.compile(r"individual (?:statistics|yardage|figures|rushing|gains|ground gain)|(?m:^[^a-z\n]{0,6}(?:net )?yards from scrimmage)"), 1, 1500),
    # "The Game in a Nutshell", Rock Island Argus 1920: yards by player and every play by player
    ("player stats", re.compile(r"nutshell|gain and how made|summary and totals|punt average|distance of punts|(?:incompleted?|intercepted|completed) forward passes|yards lost in scrim|(?:line|end) gains?,|total yards (?:gained|lost)"), 2, 5000),
    ("team stats", re.compile(r"first downs|(?:yards|yds\.?) (?:gained|lost|penalized|by|on|rushing|passing)|passes (?:attempted|completed|intercepted|had)|(?:forward )?passes ?[.:—–]|punt(?:s|ing) ?(?:average|avg|[.:—–])|fumbles? ?(?:lost|recovered|[.:—–])|penalties|yards penalized"), 3, 1200),
    ("player stats", re.compile(r"(?m)^[^a-z\n]{0,6}(?:individual\s+(?:statistics|records?|yardage|figures|rushing|gains|ground|performances?)|yards?\s+from\s+scrimmage|ball[\s-]*carr(?:ying|iers)|rushing|ground\s+gain(?:ing|ers)|yards\s+gained\s+by|pass(?:es)?[\s-]+(?:receiving|receivers|receptions|caught|catching)|receiving|receivers)[^\n]{0,25}$"
     r"(?=(?:.{0,120}?\b(?:atts?|tries|carries|times|tc|yds|yards|net|ave|avg|average|gain|gained|lost|comp|caught)\b){2})", re.S), 1, 1500),
    ("play by play", re.compile(r"play[\s-]+by[\s-]+play|(?m:^[^a-z\n]{0,4}(?:first|second|third|fourth)\s+(?:quarter|period)[^\n]{0,12}$)"), 1, 2000),
]


def get(url, timeout=45, tries=3):
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            if e.code in (403, 404):
                raise
            if e.code == 429:
                raise SystemExit("rate limited (429): stop, wait an hour, run again")
        except (OSError, http.client.HTTPException):  # dropped or cut-off answers: try again
            pass
        time.sleep(4 * (k + 1))
    raise OSError(f"no answer after {tries} tries: {url[:90]}")


PACE, _next, _lock = {"www": 4.0, "tile": 0.5}, {}, threading.Lock()  # seconds; published limits 20 and 150 requests a minute


def loc(url, timeout=60):
    host = "tile" if "//tile." in url else "www"
    with _lock:
        at = _next[host] = max(time.time(), _next.get(host, 0) + PACE[host])
    time.sleep(max(0, at - time.time()))
    return json.loads(get(url, timeout))


def fetch_loc_day(day):
    """[(issue, page, title, text)] of every page of one day that prints football and touchdown."""
    out, sp = [], 1
    while True:
        j = loc("https://www.loc.gov/newspapers/?" + urllib.parse.urlencode({"q": "football touchdown", "dates": day, "dl": "page", "fo": "json", "c": 100, "sp": sp, "at": "results,pagination"}), 90)
        for r in j["results"]:
            m = re.search(r"/resource/(\w+)/(\d{4}-\d\d-\d\d)/ed-(\d+)/\?sp=(\d+)", r["id"])
            u = re.search(r"segment=[^&]+", str(r.get("word_coordinates_url")))
            if m and u and m[2] == day:
                t = loc(f"https://tile.loc.gov/text-services/word-coordinates-service?{u[0]}&format=alto_xml&full_text=1")
                title = (r.get("partof_title") or [""])[0]
                out.append((f"loc:{m[1]}:{day}" + (f":{m[3]}" if m[3] != "1" else ""), int(m[4]) - 1, title,
                            next((v.get("full_text", "") for v in t.values() if isinstance(v, dict)), "")))
        if not (j.get("pagination") or {}).get("next") or sp >= 5:
            return out
        sp += 1


def ia_files(iid):
    """(image zip, base name of the text files) of an Internet Archive item."""
    names = [f["name"] for f in json.loads(get(f"https://archive.org/metadata/{iid}/files")).get("result", [])]
    return next((n for n in names if n.endswith(("_jp2.zip", "_tif.zip"))), ""), next((n[: -len("_hocr_searchtext.txt.gz")] for n in names if n.endswith("_hocr_searchtext.txt.gz")), "")


def fetch_ia(iid):
    """(issue, image zip, file base, [page text], note) of one Internet Archive issue."""
    for pat, rep in SLUG_BASE:
        if pat.match(iid):
            base = pat.sub(rep, iid)
            z = f"{base}_jp2.zip"
            break
    else:
        z, base = ia_files(iid)
        if not base:
            return iid, z, "", None, "no text layer"
    u = f"https://archive.org/download/{iid}/{urllib.parse.quote(base)}_hocr_"
    idx = json.loads(gzip.decompress(get(u + "pageindex.json.gz")))
    text = gzip.decompress(get(u + "searchtext.txt.gz")).decode("utf-8", "replace")
    return iid, z, base, [text[p[0]:p[1]] for p in idx], None


def page_url(iid, z, base, n, region="full", size="max"):
    kind = z[-7:-4]
    f = f"{iid}/{z}/{base}_{kind}/{base}_{n:04d}.{kind}"
    return f"https://iiif.archive.org/image/iiif/3/{urllib.parse.quote(f, safe='')}/{region}/{size}/0/default.jpg"


BLANK, TILES, LAP = 300, (4, 3), 70  # fewer letters than this = the archive has no text for the page
TESSERACT = shutil.which("tesseract") or "C:/Program Files/Tesseract-OCR/tesseract.exe"


def ocr(jpg):
    """Text of a page image, read in tiles column by column; a tile that takes over 40 seconds is left out."""
    from PIL import Image
    im = Image.open(io.BytesIO(jpg)).convert("L")
    (w, h), (nx, ny), out = im.size, TILES, []
    for x in range(nx):
        for y in range(ny):
            buf = io.BytesIO()
            im.crop((max(0, x * w // nx - LAP), max(0, y * h // ny - LAP), min(w, (x + 1) * w // nx + LAP), min(h, (y + 1) * h // ny + LAP))).save(buf, "PNG")
            try:
                r = subprocess.run([TESSERACT, "-", "-", "--psm", "3", "-l", "eng"], input=buf.getvalue(), capture_output=True, timeout=40, env={**os.environ, "OMP_THREAD_LIMIT": "1"})
                out.append(r.stdout.decode("utf-8", "replace"))
            except subprocess.TimeoutExpired:
                pass
    return "\n".join(out)


def blanks(pages):
    return [n for n, t in enumerate(pages) if len(t) < BLANK]


_rx = {}


def _names(pair):
    """Two (nickname pattern, any-name pattern) for "CHI-CRD"; clubs of one town can only be told by nickname."""
    if pair not in _rx:
        a, b = (CLUB.get(t, (t, t)) for t in pair.split("-"))
        same = set(a[1].split("|")) & set(b[1].split("|"))
        _rx[pair] = [(re.compile(rf"\b(?:{n})\b"), re.compile(rf"\b(?:{n if same else n + '|' + t})\b")) for n, t in (a, b)]
    return _rx[pair]


def _score(names, a, b):
    """The final score: "7 to 6" / "7-6" either way round, or each club with its own points ("Bears, 7; Packers, 6")."""
    n = lambda x: "(?:0|o|nothing)" if int(x) == 0 else str(int(x))
    A, B = (rx.pattern for _, rx in names)
    own = [rf"{x}[^\d]{{1,12}}?{n(p)}(?!\d)\D{{1,25}}?{y}[^\d]{{1,12}}?{n(q)}(?!\d)" for x, p, y, q in ((A, a, B, b), (B, b, A, a))]
    pair = [rf"(?<![\d-]){n(x)}\s*(?:to|[-–—~.,:]{{1,2}})\s*{n(y)}(?![\d-])" for x, y in {(a, b), (b, a)}]
    return re.compile("|".join(own + pair))


def find(pages, games):
    """Rows (page, game, kind, football words, times both are named, nicknames, score seen, position, snippet)."""
    rows, inside = [], lambda s, lo, hi: bisect.bisect_left(s, hi) - bisect.bisect_left(s, lo)
    anyof = {rx for g in games for _, rx in _names(g[1])}
    for n, t in enumerate(pages):
        low = t.lower()
        if len(low) != len(t) or not any(w in low for w in WORTH):
            if len(low) == len(t):
                continue
            low = "".join(c.lower() if c.isascii() else c for c in t)  # a few letters change length in lower case
        at_, ball, on = {rx: [m.start() for m in rx.finditer(low)] for rx in anyof}, None, []  # on = games on this page
        for gid, pair, pa, pb in games:
            names = _names(pair)
            a, b = (at_[any_] for _, any_ in names)
            spots = [x for x in a if inside(b, x - NEAR, x + NEAR + 1)]
            if not spots:
                continue
            ball = ball if ball is not None else [m.start() for m in FOOTBALL.finditer(low)]
            best = None
            for x in spots:
                lo, hi = max(0, x - REACH), x + REACH
                words, said = inside(ball, lo, hi), min(inside(s, lo, hi) for s in (a, b))
                best = max(best or (0,), (words >= STORY and said >= 3, words, said, -x))
            nicks = sum(any(p.search(low, max(0, x - NEAR), x + NEAR) for x in spots) for p, _ in names)
            rx = _score(names, pa, pb)
            seen = next((m for x in spots for m in [rx.search(low, max(0, x - NEAR), x + NEAR)] if m), None)
            on.append((gid, spots, best, nicks, bool(seen), names, seen.start() if seen else -best[3]))
        for gid, spots, (story, words, said, neg), nicks, seen, _, at in on:
            snip = lambda p: re.sub(r"\s+", " ", t[max(0, p - 60):p + 100]).strip()
            row = lambda kind, p: rows.append((n, gid, kind, words, said, nicks, int(seen), p, snip(p)))
            if story or words >= 3 or seen:  # otherwise the two clubs are only named
                row("story" if story else "brief" if words >= 3 else "score", at if seen else -neg)
        took = set()
        for kind, rx, need, reach in KINDS if on else ():
            ms = [(m.start(), re.sub(r"[^a-z]", "", m.group())[:9]) for m in rx.finditer(low)]
            for i, (p, _) in enumerate(ms):
                if len({w for q, w in ms[i:i + 40] if q - p <= 700}) < need:
                    continue
                # the game whose clubs are printed at the table owns it, else the nearest one
                named, far, g = min(((-sum(bool(rx_.search(low, max(0, p - 150), p + 200)) for _, rx_ in g[5]), min(abs(p - x) for x in g[1]), g) for g in on), key=lambda x: x[:2])
                if far <= (reach if not named else 3 * reach if named == -1 else len(t)) and (g[0], kind) not in took:
                    took.add((g[0], kind))
                    rows.append((n, g[0], kind, g[2][1], g[2][2], g[3], int(g[4]), p, re.sub(r"\s+", " ", t[max(0, p - 20):p + 140]).strip()))
    return rows


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--plan", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--ocr", action="store_true", help="read the pages the archive has no text for")
    ap.add_argument("--minutes", type=float, default=100); ap.add_argument("--threads", type=int, default=3)
    a = ap.parse_args()
    plan = json.loads(gzip.decompress(Path(a.plan).read_bytes()))
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    t0, ok, bad = time.time(), 0, 0

    def one(p):
        if time.time() - t0 > a.minutes * 60:
            return None
        if p["id"].startswith("locday:"):
            try:
                pages = fetch_loc_day(p["id"][7:])
            except (OSError, ValueError, KeyError) as e:
                return [(p["id"], None, None, None, repr(e)[:150], "", "", [])]
            by = {}
            for iid, n, title, text in pages:
                by.setdefault(iid, [title, []])[1].append((n, text))
            return [(p["id"], len(pages), "", "loc", None, "", "", [])] + [
                (iid, len(L), "", "loc", title, "", "", [(n, *r[1:]) for n, text in L for r in find([text], p["games"])]) for iid, (title, L) in by.items()]
        try:
            _, z, base, pages, note = fetch_ia(p["id"])
        except (OSError, ValueError, KeyError) as e:
            return [(p["id"], None, None, None, repr(e)[:150], "", "", [])]
        pages, mine = pages or [], []
        rows = find(pages, p["games"])
        # most blank pages are advertising: read them only when the issue shows no game story (pilot: 36 pages, 1 find)
        for n in blanks(pages) if a.ocr and not any(x[2] == "story" for x in rows) else ():
            try:
                pages[n] = ocr(get(page_url(p["id"], z, base, n, size="2800,"), 90))
                mine.append(n)
            except OSError as e:
                print(f"  page {n} of {p['id']}: {e!r}"[:200], flush=True)
        left = [n for n in blanks(pages) if n not in mine]
        return [(p["id"], len(pages), z, base, note, " ".join(map(str, left)), " ".join(map(str, mine)), find(pages, p["games"]) if mine else rows)]

    with cf.ThreadPoolExecutor(a.threads) as ex, gzip.open(out / "issues.jsonl.gz", "wt", encoding="utf-8") as fi, \
            gzip.open(out / "sections.jsonl.gz", "wt", encoding="utf-8") as fs:
        for f in cf.as_completed([ex.submit(one, p) for p in plan]):
            got = f.result()
            if got is None:
                continue
            ok, bad = ok + (got[0][1] is not None), bad + (got[0][1] is None)
            for iid, n, z, base, note, left, mine, rows in got:
                fi.write(json.dumps([iid, n, z, base, note, FINDER, left, mine]) + "\n")
                for x in rows:
                    fs.write(json.dumps([iid, *x]) + "\n")
            if (ok + bad) % 25 == 0:
                print(f"{ok} read, {bad} failed, {time.time() - t0:.0f}s", flush=True)
    print(f"done: {ok} read, {bad} failed, {len(plan) - ok - bad} left for the next run, {time.time() - t0:.0f}s")
    if bad > 10 and bad > ok:
        sys.exit("mostly failures")


if __name__ == "__main__":
    main()
