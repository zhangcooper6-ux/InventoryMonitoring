# Cross-Warehouse Order Report Performance

## Query Plan

The `mabang_order_multi_warehouse` report aggregates candidates in one indexed
order/item join per calendar day. It ranges over the covered order index by
`create_date` and looks up item warehouses using the covered order/warehouse
index, returning only cross-warehouse candidates. This replaces transferring
every normal order ID and performing item lookups in batches of 1,000.
The join intentionally reads no item counts, shop names or order statuses:
these columns force random reads of wide order rows and are applied to the
much smaller candidate set instead. Exact order-number queries retain their
existing indexed lookup and warehouse-check path.

Exact order-number searches bypass the date/header-item-count filters, while
both single and bulk order searches intersect the selected shop and order
status. Date queries retain all filters, and resolution counts and cross-page
selection use the full matching candidate set.
`MIN(stock_warehouse_id) <> MAX(stock_warehouse_id)` has the same NULL and
duplicate semantics as `COUNT(DISTINCT stock_warehouse_id) > 1`.

The following indexes are declared in the models. They already existed on the
checked database; no production DDL was needed. Other existing deployments must
check for equivalent indexes before rolling out this query.

```sql
CREATE INDEX idx_mo_created_plat_order
    ON mabang_orders (create_date, platform_order_id);
CREATE INDEX idx_moi_plat_wh_id
    ON mabang_order_items (platform_order_id, stock_warehouse_id);
```

The API returns `sql_duration_ms` (database calls including fetching results)
and `sql_query_count`. The page shows this duration and retains total request
duration in the tooltip. Other report endpoints fall back to request duration.

## Instance Findings (2026-11-27)

Read-only checks on MySQL 8.0.46, `inventory_reconcile`, found:

- Order table and indexes: approximately 45,495 MiB.
- Item table and indexes: approximately 16,169 MiB.
- `innodb_buffer_pool_size`: 134217728 bytes (128 MiB).
- `Innodb_buffer_pool_wait_free`: more than 13 million since startup.
- Both covering indexes were present and used by the query plans.

The original single-day order scan exceeded a 10-second statement limit;
the covered ID scan for the same date returned 21,794 IDs in about 1 second.
The optimized full single-day report returned 6 exceptions in about 7 seconds.
A four-calendar-day default range returned 29 exceptions in about 21 seconds,
but other runs hit statement limits. These are observations under live load,
not latency guarantees: the small buffer pool still causes disk I/O variability.

Before changing database memory, check the host's available RAM, the MySQL
container's memory limit and the needs of other services. Increase the buffer
pool within that budget, reserve room for connections and other allocations,
and persist the chosen setting in the instance/container configuration. Do not
increase SQL timeouts as a substitute for fixing memory pressure.

Reference: https://dev.mysql.com/doc/refman/8.0/en/innodb-buffer-pool-resize.html

## Validation

```powershell
.\venv\Scripts\python.exe -m unittest tests.test_scenario_reports -v
```

The isolated fixtures cover filters, resolution counts, pagination, all matched
keys, deterministic ordering, warehouse NULL/duplicate values, exact order IDs,
date boundaries and the date-range guard.

## CSV Export (2026-11-30)

Previously, `/api/reports/export` reran the entire report query with a
3,000-row page size. The browser opened a new window and could not report
server failures. The other two scenarios produced only a placeholder header.

Successful report queries now return an `export_token`. The cross-warehouse
report saves its complete matched metadata and the displayed page's details
without additional SQL. The other scenarios save the full matched order IDs
and the displayed page. Export uses this snapshot and fetches any remaining
details by order ID in batches of 200, without repeating candidate selection,
date scans, counts or resolution filtering. CSV includes every matched page,
independent of the cross-page checkbox selection limit.

Matched membership and captured values reflect the successful query. Details
not yet displayed are read at export time. Missing orders return an explicit
409 error instead of silently exporting an incomplete file. Download failures
are returned before CSV headers are sent, so the page can display the error.

Snapshots use atomic JSON files in ignored `data/scenario_report_exports/`,
shared by application workers on the same host. They expire after 30 minutes;
new queries prune old files to a limit of 100 snapshots and 128 MiB. Expired
or evicted tokens require a fresh query and never trigger a hidden rescan.
No database migration is required. Multiple hosts would require shared
snapshot storage or session routing before using this mechanism.

The browser exports the last completed query even if filter controls have
subsequently been edited. It disables duplicate downloads, shows an exporting
state, and reports errors. New or failed queries invalidate the previous
token, and stale query responses cannot replace a more recent result.

Validation included 16 isolated report/export tests and the browser workflow
in `tests/scenario_report_export_ui.cjs`. A read-only live check with 20 matched
orders and a one-row displayed page exported all 20 rows in approximately
2.5 seconds, issuing one indexed item-detail query and no range rescan. A
separate HTTP request read the same snapshot across processes successfully.
These measurements are sample observations under current database load.

## Date Selection And Query Load (2026-11-30)

The initial view queries three calendar days including today in Beijing time.
All shortcuts now use that same inclusive convention: on November 30, three
days means November 28-30 and 30 days means November 1-30. Previously they
subtracted the full number, resulting in four and 31 inclusive calendar days,
and formatted the date in UTC. Manual ranges enforce 31 inclusive days.

Date shortcuts select a pending range; the query button submits it once.
The previous shortcut automatically queried, so clicking the query button
afterward submitted a duplicate expensive request. Identical active requests
are now ignored and query/refresh buttons are disabled during loading.
The page shows the range actually requested, Beijing time, elapsed seconds,
completion or failure, and distinguishes pending dates from displayed results.
Exact order-number searches explicitly show that date filtering is bypassed.

Candidate joins use disjoint calendar-day boundaries, including identical
start/end timestamps. The database still reads every order/item index entry
in the requested range. Under live load, a one-hour sample went from about
0.7 seconds to read normal IDs plus 4.9 seconds for one warehouse batch to
about 1.8 seconds for the join. A full-day candidate join returned 11 matches
in about 9.4 seconds; another full-day attempt reached a 10-second test cap.
A full 30-day latency target has not been established.

The remote database still has a 128 MiB buffer pool. Read-only diagnostics
also observed two concurrent report aggregations and long-running sales-order
reads/writes. These conditions remain a limit on first-query performance;
removing duplicate requests and SQL round trips does not eliminate disk I/O.
The database host's/container's available memory was not accessible from the
local Windows Docker service, so no server memory setting was changed.

Validation: 18 isolated report/export tests, the export browser regression,
and `tests/scenario_report_dates_ui.cjs` covering Beijing dates in a US-timezone
browser, presets, request counts, duplicate suppression and query status.

## Voided Order Items (2026-11-30)

Sales-order comparison excludes detail rows whose `status` is `'4'`. This is
the item status rather than the order header's status or `stock_status`.
NULL and empty historical item statuses retain their existing participation.

The date-range join first selects a superset using the existing covering
warehouse index. Only these candidate orders are checked again with the
status predicate, in batches of 500. Exact order-number queries use the same
active-item check. Thus a voided row cannot create a cross-warehouse anomaly,
while status reads do not force random table lookups for every normal order.

The same exclusion applies to warehouse mismatch detection, report warehouse
and SKU summaries, displayed-page counts, detail-dialog warehouse totals, and
CSV detail lookups. Existing source rows and sync ingestion are preserved;
no data deletion or schema migration is required. Old export snapshots are
invalidated by a rule version and require a new report query.

Read-only verification of order `202611250237_01` found 14 source rows: SKU
`3000523` has status `'4'`, and all 13 remaining rows share one warehouse.
It must therefore not appear as a cross-warehouse exception.

## Bulk Order Status Filters (2026-11-30)

The cross-warehouse report previously applied shop and order status only to
date-range searches, even though the browser also sent these parameters for
single and bulk order searches. Both filters now apply to candidate metadata
before totals, resolution counts, paging, selection keys and export snapshots
are generated. Input platform and ERP numbers are still deduplicated and
processed in batches. Exact order searches continue bypassing the date range.

Regression coverage includes mixed statuses, platform/ERP identifiers, empty
results, NULL statuses, more than 500 input identifiers, shop and resolution
intersections, paging and CSV content. Export snapshots from the previous
filter rule version require a fresh query.

The initial view, today/3/7/15/30-day shortcuts and reset all select shipped
orders (`order_status=3`) by default. Users can choose another status after
selecting a date preset. All 27 isolated report/export tests pass; the date
browser regression also asserts the shipped status in query parameters.
