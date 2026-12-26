# Alder Ridge Platform, Phase 1: what did we know, and when?

A working, tested data product for a fictional private credit lender. A loan on the Watchlist cannot draw more cash, and agent bank notices arrive late and get corrected. So when audit asks "what did we know on the day we approved this drawdown?", a table that overwrites rows cannot answer.

All data is synthetic. Status: **reference build on sample data**. It runs from local files. It is not deployed and has no live feed yet (that is Phase 2).

## Try it in five minutes

You need [uv](https://docs.astral.sh/uv/) and [Task](https://taskfile.dev).

```
task setup      # install dependencies
task test       # all tests, including the 10 cases from the brief
task problem    # the problem and the fix, side by side
```

`task problem` prints this, computed from the brief's sample notices:

```
case  K (knew on)  V (about)  overwrite table  bitemporal  brief expects  verdict
Q1    12-05        12-03      WATCHLIST        NORMAL      NORMAL         overwrite table WRONG
Q5a   12-10        12-02      NORMAL           WATCHLIST   WATCHLIST      overwrite table WRONG
Q5b   12-12        12-02      NORMAL           NORMAL      NORMAL         both right
```

## Emit data and watch it flow

```
task emit -- --facilities 200 --seed 7    # synthetic notices, some late, corrected or retracted
task load                                 # Bronze, Silver (Iceberg), checks, then one late correction answered both ways
```

To see a feed arrive one notice at a time: `uv run python scripts/emit_notices.py --facilities 5 --stdout --delay 1`.

## All tasks

| Task | What it does |
|---|---|
| `task problem` | The overwrite table against the bitemporal table, on the brief's cases |
| `task demo` | Answers to cases Q1 to Q8 read from the Iceberg Silver table |
| `task emit` | Writes synthetic notices to `data/emitted/notices.jsonl` |
| `task load` | Runs the load and checks on the emitted notices |
| `task serve` | Builds the Gold star schema and one self-contained HTML report |
| `task api` | Serves the watchlist API at http://127.0.0.1:8010/docs (run `task serve` first) |
| `task spike` | Re-runs the storage timing test. `SCALE=10 task spike` is 10 million notices |

## How it works

```
raw notices -> Bronze (Parquet) -> split good and bad -> rebuild each touched event's version chain
   -> checks -> Silver (Iceberg table) -> Gold daily status
bad notice -> dead letter file with a reason      bad batch -> quarantine file with a reason
```

Every version of every event is kept with two dates: when it was true, and when we learned it.

| Path | What |
|---|---|
| `src/edp/chain.py` | The version and retraction rules |
| `src/edp/lake.py`, `pipeline.py` | Parquet and Iceberg, the load run, quarantine |
| `src/edp/asof.py` | The as-of question: which events, as known on day K, about day V |
| `src/edp/gold_model.py`, `serve.py`, `api.py` | Gold star schema, status history, the API |
| `tests/` | The spec as tests. `tests/fixtures/` holds the sample notices |

## The reasoning behind it

The brief, the options paper, the timed test, the decision record and the design doc are on the site: [aiops-insights.com/architecture](https://aiops-insights.com/architecture/).

## Not built yet

A live feed, a stream processor, a scheduler, access control, a schema contract, a catalog and semantic layer, monitoring and runbooks. These are Phase 2 and later.

## Documents in this repo

| File | What it is |
|---|---|
| `contracts/notice_feed.yaml` | Draft data contract for the notice feed, checked by tests |
| `docs/data-quality-spec.md` | Each check: what is measured, the rule, when it runs, what built means |
| `docs/readiness-checklist.md` | Production readiness items with their current state |
| `docs/post-incident-review-TEMPLATE.md` | Template for reviewing an incident |
