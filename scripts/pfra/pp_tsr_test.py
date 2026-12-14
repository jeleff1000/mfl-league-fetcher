"""PaddleOCR PP-StructureV3 table recognition on the 15 gold ruled pages: per page, tables found, columns (max cells
in a table row, summed over tables), rows vs the form's true columns.
    pp_env/Scripts/python pp_test.py"""
import json, time, re
from pathlib import Path

D = Path("tsr_pages")
truth = json.load(open(D / "truth.json"))
OUT = D / "out_pp"; OUT.mkdir(exist_ok=True)
from paddleocr import PPStructureV3
pipe = PPStructureV3(use_doc_orientation_classify=False, use_doc_unwarping=False)
res = {}
for k, t in truth.items():
    t0 = time.time()
    out = pipe.predict(str(D / f"{k}.png"))
    cols = rows = tables = 0
    for r in out:
        j = r.json if hasattr(r, "json") else r
        j = j.get("res", j)
        for tb in j.get("table_res_list", []) or []:
            html = tb.get("pred_html", "")
            trs = re.findall(r"<tr>(.*?)</tr>", html, flags=re.S)
            if not trs:
                continue
            tables += 1
            ncol = max(sum(int(m) if m else 1 for m in re.findall(r"<td(?:[^>]*colspan=\"(\d+)\")?[^>]*>", tr)) for tr in trs)
            cols += ncol; rows = max(rows, len(trs))
        try:
            r.save_to_json(str(OUT))
        except Exception:
            pass
    res[k] = dict(form=t["form"], true_cols=t["columns"], tables=tables, cols=cols, rows=rows, secs=round(time.time() - t0, 1))
    print(k, res[k], flush=True)
json.dump(res, open(OUT / "results.json", "w"), indent=1)
ok = sum(1 for r in res.values() if r["cols"] == r["true_cols"]); near = sum(1 for r in res.values() if abs(r["cols"] - r["true_cols"]) <= 2)
print(f"pp-structurev3: pages {len(res)} | columns exactly right {ok} | within 2 {near}")
