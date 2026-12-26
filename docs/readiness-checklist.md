# Production readiness checklist

Status: draft. Each item carries a stage tag. An item that does not apply is marked N/A with a reason, so the record stays complete. Current state is for this reference build only.

| Stage | Item | State |
|---|---|---|
| Design | Brief, options paper, test run and decision record written and reviewed | Done |
| Design | Failure cases listed with an owner and a first action | Done in the design doc operations section |
| Design | Data contract written | Draft in `contracts/notice_feed.yaml`, not agreed with the source |
| Build | Tests for every case in the brief | Done |
| Build | Rerun gives the same tables | Done, tested |
| Build | Silver rebuilt from raw notices gives the same rows | Done, tested |
| Build | Table layout: Silver by tenant with owner in the sort order, Gold by snapshot day | Done, tested. Bronze by load date: designed |
| Deploy | Changes pass lint and tests in CI before merge | Workflow written (`.github/workflows/ci.yml`). Not yet seen running on the hosted service |
| Deploy | Infrastructure as code and policy checks | Not done. Phase 2 |
| Operate | Alerts for quarantine, slow batch and freshness lag | Not done. Alert tool not chosen |
| Operate | Runbook for each alert, with checks, expected results and a stop condition | Not done. Template only |
| Operate | Rollback route | Silver and Gold rebuild: done, tested. Table version rollback: designed |
| Operate | On-call owner named | Not done |
| Secure | Row access by tenant and data owner | Row filter built and tested with two tenants that reuse the same ids, on Silver rows, Gold and the API. Verified identity and deny by default: not done. The filter runs after the table is read |
| Secure | Controls mapped to the frameworks the client uses | Not done. Phase 2 |
| Review | Reviewer who did not build it signs off | Not done |

Rule: nothing here is marked done without a test or a document you can open.
