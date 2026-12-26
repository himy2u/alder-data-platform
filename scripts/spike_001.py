"""Spike 001: option A (bitemporal version rows) vs option B (append-only log plus as-of query).

Synthetic data only. Engine: DuckDB in memory. Prints timings and a correctness check.
"""
import os
import platform
import statistics
import subprocess
import time

import duckdb

SCALE = int(os.environ.get("SCALE", "1"))
N_EVENTS = 740_000 * SCALE
N_FACILITIES = 100_000 * SCALE
K = "2026-09-01 12:00:00+00"
V = "2026-08-15 12:00:00+00"
OPEN = "9999-12-31 00:00:00+00"
REPEATS = 5

con = duckdb.connect()


def timed(sql, repeats=REPEATS):
    times, result = [], None
    for _ in range(repeats):
        start = time.perf_counter()
        result = con.execute(sql).fetchall()
        times.append(time.perf_counter() - start)
    return statistics.median(times), min(times), result


def once(sql):
    start = time.perf_counter()
    con.execute(sql)
    return time.perf_counter() - start


once(f"""
CREATE TABLE events AS
SELECT i AS event_id, i % {N_FACILITIES} AS facility_id,
       (hash(i*3+1) % 10000) / 10000.0 AS r_n,
       (hash(i*3+2) % 10000) / 10000.0 AS r_t,
       (hash(i*3+3) % 10000) / 10000.0 AS r_v
FROM range({N_EVENTS}) t(i)
""")
once(f"""
CREATE TABLE notices AS
SELECT e.event_id, e.facility_id, k AS source_seq_no,
       TIMESTAMPTZ '2026-01-01 00:00:00+00'
         + to_days(CAST(floor(e.r_t*300) + k * (1 + (hash(e.event_id*10+k) % 20)) AS INT)) AS recorded_from,
       TIMESTAMPTZ '2026-01-01 00:00:00+00'
         + to_days(CAST(floor(e.r_t*300) - floor(e.r_v*5) AS INT)) AS valid_from,
       CASE WHEN e.r_v > 0.9 THEN TIMESTAMPTZ '{OPEN}'
            ELSE TIMESTAMPTZ '2026-01-01 00:00:00+00'
                 + to_days(CAST(floor(e.r_t*300) - floor(e.r_v*5) + 5 + floor(e.r_v*55) AS INT)) END AS valid_to,
       CASE WHEN k = 0 THEN 'NEW'
            WHEN hash(e.event_id*10+k) % 10 = 0 THEN 'VOID' ELSE 'CORRECT' END AS action
FROM events e CROSS JOIN range(3) t(k)
WHERE k < CASE WHEN e.r_n < 0.05 THEN 3 WHEN e.r_n < 0.30 THEN 2 ELSE 1 END
""")
n_notices = con.execute("SELECT count(*) FROM notices").fetchone()[0]

BUILD_A = f"""
SELECT *,
       row_number() OVER w AS event_version,
       coalesce(lead(recorded_from) OVER w, TIMESTAMPTZ '{OPEN}') AS recorded_to,
       CASE action WHEN 'NEW' THEN 'NEW' WHEN 'CORRECT' THEN 'CORRECTION' ELSE 'RETRACTION' END AS change_type
FROM notices
WINDOW w AS (PARTITION BY event_id ORDER BY recorded_from, source_seq_no)
"""
build_a_seconds = once(f"CREATE TABLE silver_a AS {BUILD_A}")


def query_a(where_facility=""):
    return f"""
    SELECT facility_id, count(DISTINCT event_id) FROM silver_a
    WHERE recorded_from <= TIMESTAMPTZ '{K}' AND TIMESTAMPTZ '{K}' < recorded_to
      AND valid_from <= TIMESTAMPTZ '{V}' AND TIMESTAMPTZ '{V}' < valid_to
      AND change_type <> 'RETRACTION' {where_facility}
    GROUP BY facility_id ORDER BY facility_id"""


def query_b(where_facility=""):
    return f"""
    WITH latest AS (
      SELECT *, row_number() OVER (PARTITION BY event_id ORDER BY recorded_from DESC, source_seq_no DESC) AS rn
      FROM notices WHERE recorded_from <= TIMESTAMPTZ '{K}' {where_facility})
    SELECT facility_id, count(DISTINCT event_id) FROM latest
    WHERE rn = 1 AND valid_from <= TIMESTAMPTZ '{V}' AND TIMESTAMPTZ '{V}' < valid_to AND action <> 'VOID'
    GROUP BY facility_id ORDER BY facility_id"""


results = {}
for label, where in [("all facilities (daily scan)", ""), ("one facility (on demand)", "AND facility_id = 4242")]:
    a_med, a_min, a_res = timed(query_a(where))
    b_med, b_min, b_res = timed(query_b(where))
    results[label] = (a_med, b_med, a_res == b_res, len(a_res))

# write side: a late batch of 10,000 corrections for existing events
batch_sql = """
INSERT INTO notices
SELECT event_id, facility_id, 9 AS source_seq_no,
       TIMESTAMPTZ '2026-12-01 00:00:00+00' AS recorded_from, valid_from, valid_to, 'CORRECT'
FROM events e JOIN (SELECT DISTINCT event_id AS id, valid_from, valid_to FROM notices) n ON n.id = e.event_id
WHERE e.event_id % 74 = 0
"""
b_append_seconds = once(batch_sql)
a_rebuild_seconds = once(f"""
DELETE FROM silver_a WHERE event_id IN (SELECT event_id FROM events WHERE event_id % 74 = 0);
INSERT INTO silver_a
SELECT * FROM ({BUILD_A}) WHERE event_id IN (SELECT event_id FROM events WHERE event_id % 74 = 0)
""")

cpu = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True, check=False).stdout.strip()
mem = int(subprocess.run(["sysctl", "-n", "hw.memsize"], capture_output=True, text=True, check=False).stdout.strip()) / 2**30
print(f"machine: {cpu}, {mem:.0f} GiB RAM, python {platform.python_version()}, duckdb {duckdb.__version__}")
print(f"data: {n_notices:,} notices, {N_EVENTS:,} events, {N_FACILITIES:,} facilities, K={K}, V={V}")
print(f"build option A table (window over all notices): {build_a_seconds:.2f} s")
print(f"{'question':32} {'A median s':>11} {'B median s':>11} {'B / A':>7} {'same answer':>12} {'rows':>7}")
for label, (a, b, same, rows) in results.items():
    print(f"{label:32} {a:11.4f} {b:11.4f} {b / a:7.1f} {same!s:>12} {rows:7,}")
print(f"late batch: option B append {b_append_seconds:.3f} s | option A rebuild of touched events {a_rebuild_seconds:.3f} s")
