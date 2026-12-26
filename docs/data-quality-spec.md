# Data quality spec: agent bank notice feed

Status: draft. Checks marked Built run in this repo and have tests. Checks marked Designed do not exist yet.

Each check has three parts: what is measured, the rule, and when it runs.

| Check | Measured | Rule | Runs | Action on failure | Status |
|---|---|---|---|---|---|
| Notice has an event | `event_id` present | Not empty | Every batch, before Silver | Dead letter `missing_event_id` | Built |
| Known action | `action` | NEW, CORRECT or VOID | Every batch | Dead letter `unknown_action` | Built |
| Valid range | `valid_from` before `valid_to` (not for VOID) | Strictly before | Every batch | Dead letter `invalid_valid_range` | Built |
| No silent edit | Same notice id, different content | Content must match | Every batch | Dead letter `notice_changed_on_resend` | Built |
| VOID has a target | A VOID needs an earlier version | Earlier version exists | Every batch | Dead letter `void_without_earlier_version` | Built |
| Too many bad notices | Dead letters over notices in scope | At most 0.5 (assumed) | Every batch | Quarantine, nothing published | Built |
| Nothing lost | Every touched notice is in the rebuilt rows | All present | Every batch, before commit | Quarantine `reconciliation_failed` | Built |
| Chain is sound | One open row per event, no gap, no overlap, no repeated id | Holds | Every batch, before commit | Quarantine `chain_check_failed` | Built |
| Contract fields | Required fields and types in `contracts/notice_feed.yaml` | All present | Tested on fixtures and emitted notices | Not yet applied to live intake | Partly built |
| Freshness | Time from notice arrival to Gold | 30 minutes (target) | Per batch | Alert at 25 minutes | Designed |
| Volume drift | Notices per batch against recent batches | Tolerance to set from real data | Per batch | Alert | Designed |

## Tiers

Tier 1: the notice feed and Silver. A failure holds the batch. Tier 2: Gold and the API. A failure is a ticket, because Gold is rebuilt from Silver. Tiers are a proposal, not agreed with an owner.

## Cost and limits

Checks run in memory on the rebuilt rows and add no separate scan. At large batch sizes or with several writers this changes and is not measured. The 0.5 threshold is an assumption until the source's real error rate is known.
