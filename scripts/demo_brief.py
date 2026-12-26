"""Run the tracer bullet on the brief's sample notices and print Q1 to Q8 from the Iceberg table."""
import shutil
import sys
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, "src")
from edp.asof import active_events, status_for
from edp.lake import jsonl_to_parquet, read_silver_iceberg
from edp.pipeline import run_lake

OUT = Path("data/demo")
shutil.rmtree(OUT, ignore_errors=True)
OUT.mkdir(parents=True)

jsonl_to_parquet("tests/fixtures/brief_notices.jsonl", OUT / "bronze.parquet")
result = run_lake(OUT / "bronze.parquet", OUT / "warehouse", OUT / "dead_letter.jsonl")
print("run:", result)
silver = read_silver_iceberg(OUT / "warehouse")


def dt(text):
    md, hm = text.split(" ")
    return datetime(2026, int(md[:2]), int(md[3:]), int(hm[:2]), int(hm[3:]), tzinfo=UTC)


CASES = [
    ("Q1", "12-05 12:00", "12-03 12:00", "FAC-101"), ("Q2", "12-05 12:00", "12-05 12:00", "FAC-101"),
    ("Q3", "12-10 12:00", "12-03 12:00", "FAC-101"), ("Q4", "12-15 12:00", "12-08 12:00", "FAC-101"),
    ("Q5a", "12-10 12:00", "12-02 12:00", "FAC-101"), ("Q5b", "12-12 12:00", "12-02 12:00", "FAC-101"),
    ("Q6", "12-08 12:00", "12-12 12:00", "FAC-101"), ("Q7", "12-15 12:00", "12-12 12:00", "FAC-101"),
    ("Q8a", "12-10 12:00", "12-08 12:00", "FAC-102"), ("Q8b", "12-15 12:00", "12-08 12:00", "FAC-102"),
]
print(f"{'case':5} {'K':12} {'V':12} {'facility':8} {'status':20} events")
for name, k, v, fac in CASES:
    events = active_events(silver, fac, dt(k), dt(v))
    listed = ", ".join(f"{e['event_id']} v{e['event_version']}" for e in sorted(events, key=lambda e: e["event_id"])) or "none"
    print(f"{name:5} {k:12} {v:12} {fac:8} {status_for(events):20} {listed}")
