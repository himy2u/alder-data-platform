"""Build the lake on the brief's sample notices, publish the Gold star for three days, and write ONE self-contained HTML page.

The page needs no server and no install. Open data/demo/gold_report.html in any browser. Synthetic data only.
"""
import json
import shutil
import sys
from datetime import UTC, datetime
from html import escape
from pathlib import Path

sys.path.insert(0, "src")
from edp.asof import active_events, status_for
from edp.gold_model import publish_star
from edp.lake import jsonl_to_parquet, read_silver_iceberg
from edp.pipeline import run_lake
from edp.serve import facility_status, snapshots, status_history

OUT = Path("data/demo")
shutil.rmtree(OUT, ignore_errors=True)
OUT.mkdir(parents=True)
WAREHOUSE = OUT / "warehouse"


def utc(month, day, hour=12):
    return datetime(2026, month, day, hour, 0, tzinfo=UTC)


jsonl_to_parquet("tests/fixtures/brief_notices.jsonl", OUT / "bronze.parquet")
run_lake(OUT / "bronze.parquet", WAREHOUSE, OUT / "dead_letter.jsonl")
silver = read_silver_iceberg(WAREHOUSE)
seed = [json.loads(line) for line in Path("tests/fixtures/dim_facility_seed.jsonl").read_text().splitlines()]
for day_of_month in (5, 10, 15):
    publish_star(silver, seed, utc(12, day_of_month), WAREHOUSE)


def day(k):
    return k.strftime("%b %d")


def table(headers, rows):
    head = "".join(f"<th>{escape(h)}</th>" for h in headers)
    body = "".join("<tr>" + "".join(f"<td>{escape(str(c))}</td>" for c in r) + "</tr>" for r in rows)
    return f'<div class="scroll"><table><tr>{head}</tr>{body}</table></div>'


ks = snapshots(WAREHOUSE)
data = {
    k.isoformat(): {
        "label": day(k),
        "rows": [{"facility_id": r["facility_id"], "borrower": r["borrower_name"], "line": r["business_line"],
                  "status": r["status_label"], "events": [e["event_name"] for e in r["events"]]}
                 for r in facility_status(WAREHOUSE, k)],
    }
    for k in ks
}
lines = sorted({row["line"] for d in data.values() for row in d["rows"]})
latest = ks[-1].isoformat()

history = status_history(WAREHOUSE)
over_time = table(["Facility", "Borrower"] + [day(k) for k in ks],
                  [[fac, h["borrower_name"]] + [h["by_snapshot"][k] for k in ks] for fac, h in sorted(history.items())])


def audit_row(label, k, v):
    events = active_events(silver, "FAC-101", k, v)
    names = ", ".join(sorted(e["stress_event_type_id"] for e in events)) or "none"
    return [label, day(k), day(v), status_for(events).replace("_", " ").title(), names]


audit = table(["Question", "We knew on", "Asking about", "Status", "Events"],
              [audit_row("Before the late notice", utc(12, 5), utc(12, 3)),
               audit_row("After the notice", utc(12, 10), utc(12, 3))])

options_k = "".join(f'<option value="{escape(k)}"{" selected" if k == latest else ""}>{escape(d["label"])}</option>' for k, d in data.items())
options_line = '<option value="">All business lines</option>' + "".join(f'<option value="{escape(x)}">{escape(x)}</option>' for x in lines)
payload = json.dumps(data).replace("</", "<\\/")

PAGE = """<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Loan stress watchlist (sample data)</title>
<style>
body{font:16px/1.5 system-ui,sans-serif;max-width:900px;margin:0 auto;padding:1rem;color:#222}
h1{font-size:1.35rem;margin:.2rem 0}h2{font-size:1.05rem;margin:1.8rem 0 .5rem}
.note{color:#666;font-size:.9rem}.controls{display:flex;gap:.6rem;flex-wrap:wrap;margin:1rem 0}
select{font:inherit;padding:.5rem;border:1px solid #bbb;border-radius:6px;background:#fff;flex:1;min-width:10rem}
.scroll{overflow-x:auto}table{border-collapse:collapse;width:100%;min-width:30rem}
th,td{border:1px solid #ddd;padding:.45rem .6rem;text-align:left}th{background:#f3f3f7}
.pill{padding:.1rem .5rem;border-radius:999px;background:#eee}.Watchlist{background:#fff1c9}.High{background:#ffd4d4}
</style></head><body>
<h1>Loan stress watchlist</h1>
<p class="note">Synthetic sample data. Pick a day and a business line. Every table answers the question above it.</p>
<div class="controls"><select id="k" aria-label="Snapshot day">__OPTIONS_K__</select>
<select id="line" aria-label="Business line">__OPTIONS_LINE__</select></div>
<h2>Which loans need closer watching?</h2><div class="scroll"><table id="watch"></table></div>
<h2>How many loans are in each status?</h2><div class="scroll"><table id="counts"></table></div>
<h2>How did each loan change from day to day?</h2>__OVER_TIME__
<h2>What did we know then? Same loan, same past date (Dec 03), asked on two days</h2>__AUDIT__
<p class="note">The first three answers are copied from the Gold tables of the reference build. The last reads the Silver history, because it needs two dates.</p>
<script>
const DATA = __PAYLOAD__;
const sel = id => document.getElementById(id);
function fill(table, headers, rows){
  table.replaceChildren();
  const head = table.insertRow();
  headers.forEach(h => { const th = document.createElement("th"); th.textContent = h; head.appendChild(th); });
  if(!rows.length){ const r = table.insertRow(); const c = r.insertCell(); c.colSpan = headers.length; c.textContent = "Nothing to show"; return; }
  rows.forEach(values => { const r = table.insertRow(); values.forEach(v => { r.insertCell().textContent = v; }); });
}
function render(){
  const day = DATA[sel("k").value], line = sel("line").value;
  const rows = day.rows.filter(r => !line || r.line === line);
  fill(sel("watch"), ["Facility","Borrower","Business line","Status","Events in effect"],
    rows.filter(r => r.status !== "Normal").map(r => [r.facility_id, r.borrower, r.line, r.status, r.events.join(", ")]));
  const counts = {};
  rows.forEach(r => { const key = r.line + "|" + r.status; counts[key] = (counts[key] || 0) + 1; });
  fill(sel("counts"), ["Business line","Status","Loans"],
    Object.keys(counts).sort().map(key => [...key.split("|"), counts[key]]));
}
sel("k").addEventListener("change", render); sel("line").addEventListener("change", render); render();
</script></body></html>"""

page = (PAGE.replace("__OPTIONS_K__", options_k).replace("__OPTIONS_LINE__", options_line)
        .replace("__OVER_TIME__", over_time).replace("__AUDIT__", audit).replace("__PAYLOAD__", payload))
(OUT / "gold_report.html").write_text(page)
print("wrote", OUT / "gold_report.html")
