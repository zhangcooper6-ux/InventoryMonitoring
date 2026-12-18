# Sales-Order Incremental Sync

## Findings On 2026-12-01

Read-only checks found the task enabled every five minutes. The database
override `mabang_orders_sync_chunk_hours=0.25` takes precedence over YAML's
one-hour setting. Each 15-minute checkpoint reads another ten minutes before
its start, so each slice queries 25 minutes of source updates across all five
order statuses. A checkpoint advances only when that whole slice completes.

The watermark was initially November 30 at 20:10 and later reached 20:55,
with December 1 update timestamps. It is progressing slowly, rather than
stopped. The user's previously observed 20:25 can regress because the old
code allows separate tasks to overwrite checkpoints from an earlier start.
This race exists in code; there is no historical audit to prove which write
caused an individual regression.

Concurrent sales-order INSERT/UPSERT statements were visible from both the
database server's host and the local application's host. The remote HTTP
service still exposes the older watermark API. The scheduler's existing
`RUNNING` label means enabled/registered, not proof that one task is currently
executing. No durable execution history or usable application log was present
in this checkout.

Five source API first-page reads took about 0.7-1.8 seconds each. In contrast,
database UPSERT statements were active for tens of seconds, and the 128 MiB
InnoDB buffer pool showed about 23.6 million wait-free events and 172 million
physical reads since startup. `Innodb_row_lock_current_waits` also reported
substantial lock pressure. The application account cannot read InnoDB
transaction and lock-wait detail tables, so blocking transaction ownership
could not be established. These figures are diagnostic samples, not latency
guarantees or a conclusion about every source page.

## Implementation

`services/mabang_order_sync.py` coordinates incremental runs with a local
thread lock and a zero-wait MySQL advisory lock on a dedicated connection.
Scheduled and manually triggered incremental runs use the same service entry.
The lock connection is verified before page operations and checkpoint writes;
exceptions release it, and process termination releases the MySQL lock.
Watermark editing and reset acquire the same lock and return HTTP 409 during
an active new-version run. Explicit window/historical imports retain their
existing behavior and are not covered by the incremental-run lock.

Successful slices update checkpoints using one conditional UPSERT that can
only advance the stored value. A partial run reports its actual completed
checkpoint separately from its intended target. API errors, missing/repeated
cursors, an unfinished page at the page limit, missing order identifiers and
partial saves fail the window. Failed per-order save fallback now raises
instead of silently treating a partially persisted batch as successful.

The service and watermark API share option resolution, including both legacy
and current safety-buffer keys. Actual query span including overlap is capped
at 24 hours. Service timestamps use Asia/Shanghai explicitly.

`mabang_orders_sync_progress` stores status, owner, slice range, page and order
status, fetched/saved counts, API/save elapsed seconds, heartbeat and errors.
It is updated at page boundaries. A heartbeat in the SAVING phase remains
unchanged while that page's database transaction is blocked. The scheduler
page refreshes this information every 15 seconds while visible. A RUNNING
record without the advisory lock is shown as interrupted.

## Rollout And Recovery

Every process/host that runs the incremental job must use the updated code;
older versions do not honor advisory locks or conditional checkpoint writes.
Keep one scheduler owner while updating both hosts. The source API and mirror
still sync all five statuses; the report page's shipped default does not
restrict synchronization.

Do not jump the watermark to the current time: that would skip the backlog.
Retain the last completely persisted checkpoint. After eliminating concurrent
writers and sizing the database buffer pool against the actual server/container
memory budget, measure one bounded slice before changing the 15-minute override.
A larger slice reduces repeated overlap but delays checkpoint visibility;
reducing overlap changes the late-arrival safety margin and is not done here.

No database schema, memory, scheduler configuration or remote deployment was
changed by this patch. Real source checks were read-only. Live advisory-lock
verification used two database connections and changed no business data.

## Validation

```powershell
.\venv\Scripts\python.exe -m unittest tests.test_mabang_order_sync tests.test_scenario_reports tests.test_locad_returns tests.test_locad tests.test_mabang_virtual_skus tests.test_mabang_virtual_sku_list -q
node tests/mabang_order_sync_progress_ui.cjs
```

Tests cover status and cursor traversal, API/page/save failures, checkpoint
monotonicity, actual partial-run boundaries, lock contention and release,
lock-connection ownership, reset exclusion, option compatibility, the retry
fallback failure, and progress rendering.
