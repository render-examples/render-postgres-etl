# Incremental API → Postgres sync

Pull records from a paginated REST API on a schedule and land them in Render
Postgres, without re-pulling everything and without duplicating rows. A crash on
page 47 of a run resumes at page 47, and every write is an idempotent upsert
guarded so a replayed older record can never overwrite a newer one.

It runs end to end with no external credentials — the default connector is a
deterministic synthetic source. A new API is one connector file plus its contract
tests; no orchestration registry changes.

```
run_sync                                   [orchestrator, no retries]
├─ migrate                                 idempotent DDL
├─ open_run                                claims a DB lease, computes [since, until)
├─ fetch_slice ×8   ── in parallel ──▶     each paginates its own time window,
│                                          checkpointing after every page
├─ load_batch                              staging → target, guarded upsert
└─ advance_watermark                       only after the load commits
```

Every one of those is a registered task, so every one is its own node in the
Dashboard run tree. The two small ones (`open_run`, `advance_watermark`) are tasks
specifically so you can see where a run got to.

## Why this exists

These are the two things that go wrong when you hand-roll an incremental sync,
and both of them fail *silently*:

**Checkpointing.** Progress is durable in Postgres, not in process memory. A task
that dies on page 47 does not restart the window — it re-reads its own cursor and
carries on. Without this, every transient API error costs you the whole window,
and long windows may never complete at all.

**Idempotent upserts.** Render retries a failed task run automatically, so
delivery is at-least-once by construction. Every write is
`insert … on conflict do update`, with a `where` clause that drops rows older than
what is already stored. Without it, a replayed page reverts corrections that a
later page already made, and your table drifts away from the source with nothing
in any log to tell you.

## Architecture

| Service | Type | Role |
| --- | --- | --- |
| `api-sync` | Workflow (Python) | Task definitions; all sync logic |
| `sync-db` | Postgres | Destination tables **and** sync state |
| `api-sync-trigger` | Cron Job | Starts `run_sync` on a schedule via the Render API |

The cron job exists because Workflows do not yet support native scheduling. It is
a thin trigger-and-watch script, not a place for business logic. Keeping it alive
prevents overlapping **scheduled** cron instances. It cannot serialize Dashboard,
API, and backfill starts, so `open_run` also claims a Postgres lease on
`(connector, stream)`. A second active run fails before it can write or clean
staging.

`sync-db` holds both the data and the state on purpose. The watermark advancing
and the rows landing need to be transactionally related, and a second datastore
would make that a distributed-commit problem for no benefit.

### Rows never travel through task return values

Task arguments and results are JSON moving through the Render API, and **every
task run gets a fresh instance with a fresh filesystem** — nothing one task writes
to disk is visible to another. So `fetch_slice` writes rows straight into a
staging table and returns only counts and cursors.

Returning a page of records from a task so the orchestrator can hand it to a
loader is the obvious first design, and it falls over as soon as the payload is
real. Postgres is the shared medium.

### Why time slices, not parallel pages

Cursor pagination cannot be parallelized: you cannot request page 47 without
having seen page 46. So the fan-out is over **time windows**. `[watermark, now)`
is split into `SYNC_SLICE_COUNT` slices, and each slice gets its own task that
paginates sequentially within its own window. Slices are independent, so they
genuinely parallelize, and the shape generalizes to any API with a filterable
change-ordering field.

`tests/test_windows.py` asserts the property this depends on: the slices partition
the window exactly — no record fetched twice, none missed.

## Deploy

Blueprints do not yet support Workflow services, so this is **two steps**, not a
one-click deploy.

**1. Deploy the Blueprint.** Point Render at this repo's `render.yaml`. It creates
`sync-db` (Postgres) and `api-sync-trigger` (the cron job).

**2. Create the Workflow service.** Dashboard → **New** → **Workflow**, from the
same repo:

| Setting | Value |
| --- | --- |
| Language | Python |
| Build command | `pip install -r requirements.txt` |
| Start command | `python main.py` |
| Region | same as `sync-db`, so it reaches the database over the private network |

Add `DATABASE_URL` to the Workflow's environment, using `sync-db`'s **internal**
connection string.

`.python-version` pins 3.12. The code uses `datetime.UTC`, so 3.11 is the floor.

**3. Wire the trigger.** On `api-sync-trigger`, set `RENDER_API_KEY` and set
`WORKFLOW_TASK_SLUG` to the slug shown in the Dashboard for `run_sync` (it looks
like `api-sync/run_sync`). The task slug does not exist until the Workflow does,
which is why this step is last.

Then trigger the first run manually from the Dashboard with input `[]`.

### Local development

Worth knowing about, because most readers don't:

```bash
render workflows dev -- python main.py
render workflows tasks start run_sync --local --input='[]'
```

## Watch it work

Trigger `run_sync`. In the Dashboard you get the run tree, with eight
`fetch_slice` runs side by side. With the shipped defaults the first run covers
seven days at one synthetic record per 15 seconds:

```sql
select count(*), min(source_updated_at), max(source_updated_at) from fake_charges;
--  40320 | ...
```

The state tables are worth a look too, because they are the whole mechanism:

```sql
select * from sync_state;                              -- one row, the watermark
select * from sync_lease;                              -- empty after completion
select slice_index, pages_fetched, rows_staged, cursor, status
  from sync_slice where run_id = (select run_id from sync_run
                                  order by created_at desc limit 1);
```

## Watch it survive a crash

This is the demo worth your time. Set on the Workflow service:

```
FAKE_FAIL_ON_PAGE=47
```

Trigger `run_sync` again. Slice 0 raises partway through page 47; Render retries
that task; the retry resumes at page 47 and the run completes. In the logs for the
retried task:

```json
{"event": "slice_resumed", "slice_index": 0, "cursor": "47", "pages_already_fetched": 46}
{"event": "slice_complete", "slice_index": 0, "pages_fetched": 51, "pages_this_attempt": 5, "resumed": true}
```

`pages_this_attempt: 5` is the point. The retry fetched pages 47–51 and **did not
re-fetch pages 1–46**. The final row count matches an uninterrupted run exactly,
because it is the same set of records either way.

The injected failure only fires on a slice's first attempt — otherwise the retry
would hit it again and the slice would just fail permanently, demonstrating the
opposite of the point. Unset `FAKE_FAIL_ON_PAGE` when you're done.

The same behavior, asserted rather than demonstrated, is in
`tests/test_resume.py::test_retry_resumes_at_the_failing_page_and_refetches_nothing`.

## How checkpointing actually works

`sync_slice` is the checkpoint. One row per `(run_id, slice_index)`:

| column | meaning |
| --- | --- |
| `window_start`, `window_end` | this slice's sub-window |
| `cursor` | last successfully persisted page cursor; `null` before the first page |
| `pages_fetched`, `rows_staged` | progress counters |
| `attempts` | how many times this slice has been tried |
| `status` | `pending` / `complete` |

Each page is written in **one transaction** that inserts the staged rows,
advances `cursor`, renews the run lease, and marks the final page complete:

```
page 46 ──┐
          ├─ BEGIN ─ insert 100 rows into stg_fake_charges ─ set cursor='47' ─ COMMIT   ✓ durable
page 47 ──┐
          ├─ BEGIN ─ insert 100 rows ─ ✗ crash
          └─ ROLLBACK: no rows, cursor still '47'
                                    ↓
                        retry reads cursor='47', resumes there
                                    ↓
          ├─ BEGIN ─ insert rows ─ set cursor='48' ─ set status='complete' ─ COMMIT   ✓
```

Both statements have to be in the same transaction. If the rows committed but the
cursor did not, the retry would duplicate work; if the cursor committed but the
rows did not, the page would be skipped and its records lost with no error
anywhere. The terminal status is in that same commit because the final page has no
next cursor; otherwise a lost response after the last page would restart at page
1. A crash therefore costs exactly one page.

## How idempotency actually works

```sql
insert into stg_fake_charges (run_id, id, ..., source_updated_at)
values (...)
on conflict (run_id, id) do update set ...
 where stg_fake_charges.source_updated_at < excluded.source_updated_at;

insert into fake_charges (id, amount, currency, status, source_updated_at)
select id, amount, currency, status, source_updated_at
  from stg_fake_charges
 where run_id = %s
on conflict (id) do update set
    amount            = excluded.amount,
    currency          = excluded.currency,
    status            = excluded.status,
    source_updated_at = excluded.source_updated_at
 where fake_charges.source_updated_at <= excluded.source_updated_at;
```

Two write boundaries carry it:

**Staging keeps the newest source version.** Stripe returns events newest-first.
The strict `<` guard means an older event later in that stream cannot replace it;
a timestamp tie keeps the first event, as required by the `Page` contract.

**The target rejects stale replays.** Without this guard, an older page silently
reverts a correction already loaded by another run. Equality is accepted at this
boundary so a late event with Stripe's second-resolution timestamp can replace an
earlier snapshot selected for the same second.

### The watermark

`advance_watermark` sets the watermark to `window_end` minus
`SYNC_OVERLAP_SECONDS`, **not** to the maximum timestamp observed in the data.
Deriving it from observed data means an empty slice, or clock skew between this
host and the API's, silently opens a gap that nothing ever goes back to fill.
Overlapping slightly on every run costs a few redundant upserts, which the
`on conflict` guard already makes free.

It refuses to advance for a run whose `load_batch` did not commit. That is what
keeps a failed load from being forgotten: the watermark stays put and the next run
re-covers the same window. The update is `greatest(watermark, new)`, so a
late-finishing run for an older window cannot drag it backwards. A retry after a
lost success response returns the already-committed watermark instead of turning
durable success into a failed run.

## Swap in your own API

One file per source, implementing the `Connector` protocol in
`connectors/base.py`:

```python
class Connector(Protocol):
    name: str
    stream: str
    target_table: str
    primary_key: tuple[str, ...]
    columns: tuple[Column, ...]

    def plan_windows(self, since: datetime, until: datetime) -> list[Window]: ...
    def fetch_page(self, window: Window, cursor: str | None) -> Page: ...
    def normalize(self, record: dict) -> dict: ...
```

`Page` is `{rows, next_cursor, has_more}`. `normalize` returns a row matching
`columns`. `plan_windows` is usually one line — `even_windows(since, until,
sync_config().slice_count)`. Nothing else in the pipeline knows your source
exists: add `connectors/yours.py`, set `SYNC_CONNECTOR=yours`, and add connector
contract tests. There is no orchestration registry to update.

Give each connector its own target table. The migration records table ownership
and gives each connector a distinct staging table, so incompatible sources cannot
silently share a physical schema. Additive columns are applied automatically;
type or primary-key drift fails during migration with a connector-level error.

`columns` is declared, never inferred from an API response. That is deliberate —
see non-goals.

### The worked example: Stripe, and why it reads `/v1/events`

`connectors/stripe.py` syncs charges from `GET /v1/events`, not
`GET /v1/charges`. This is the most useful thing in the template to internalize.

Stripe's object list endpoints only filter on `created`. A sync built on
`/v1/charges?created[gte]=…` **looks correct and quietly misses every update** —
refunds, disputes, captures, status transitions — because the charge changes but
its `created` never does. You end up with a table that is complete in row count
and wrong in most of the columns anyone cares about.

`/v1/events` is the only Stripe surface with a monotonic change-ordering field
(`event.created`). It supports the `created[gte]` / `created[lt]` window filtering
that `plan_windows` needs. Charge events carry a full Charge in `data.object`;
`charge.dispute.*` events carry a Dispute, so the connector follows its `charge`
reference and retrieves the related Charge before normalization. Any unexpected
object type fails instead of creating a bogus charge row. `source_updated_at`
comes from `event.created` — the moment the object changed — not from the charge's
own `created`.

Ask this of any source before you sync it: **is there a field that changes every
time the record changes, and can I filter and order by it?** If not, you cannot
sync it incrementally and correctly, and no amount of pipeline machinery fixes
that.

Its one real limitation: Stripe retains events for 30 days, so an initial
backfill older than that has to page `/v1/charges` by `created`. That ships as the
separate `backfill` graph, not as a branch inside `run_sync`:

```bash
render workflows tasks start backfill --input='{"since": "2025-01-01T00:00:00Z"}'
```

`open_backfill → fetch_backfill_slice → load_batch → complete_backfill` uses the
same page checkpoints and connector lease as incremental sync. Its leaf fetch
task can retry without restarting history, it cannot overlap `run_sync`, and
completion never touches the incremental watermark.

**The contrasting shape:** Shopify's object endpoints *do* expose a
change-ordering field (`updated_at_min`), so there `fetch_page` pages the object
endpoint directly and the events detour disappears. Same graph, same guarantees,
simpler connector — which is how you know the seam is real.

## Configuration

| Env var | Default | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | — | Set manually on the Workflow from `sync-db`'s internal URL |
| `SYNC_CONNECTOR` | `fake` | Which connector module to load |
| `SYNC_SLICE_COUNT` | `8` | Fan-out width |
| `SYNC_OVERLAP_SECONDS` | `300` | Lateness buffer on watermark advance |
| `SYNC_INITIAL_WATERMARK` | `7d` | Cold-start bound; a relative age or an ISO timestamp |
| `SYNC_PAGE_SIZE` | `100` | Passed to the connector |
| `SYNC_STATEMENT_TIMEOUT_MS` | `120000` | Per-session Postgres statement timeout |
| `SYNC_LEASE_SECONDS` | `9000` | Active-run lease; minimum 7500 |
| `STRIPE_API_KEY` | unset | Only read by the Stripe connector |
| `STRIPE_EVENT_TYPES` | charge events | Comma-separated event types to sync |
| `STRIPE_EVENT_RETENTION_DAYS` | `30` | Fail-fast boundary for `/v1/events` |
| `STRIPE_REQUEST_TIMEOUT_SECONDS` | `30` | Per-request HTTP timeout |
| `FAKE_INTERVAL_SECONDS` | `15` | Synthetic record spacing |
| `FAKE_FAIL_ON_PAGE` | unset | Inject a one-shot failure on this page |
| `FAKE_FAIL_ON_SLICE` | `0` | Which slice injects it; `*` for all |
| `RENDER_API_KEY` | — | Cron trigger only |
| `WORKFLOW_TASK_SLUG` | — | Cron trigger only, e.g. `api-sync/run_sync` |

### Task configuration

| Task | Plan | Timeout | Retries |
| --- | --- | --- | --- |
| `run_sync` | `standard` | 3600s | **none** |
| `fetch_slice` | `starter` | 1800s | 3, 2s base, 2× backoff |
| `load_batch` | `standard` | 900s | 2 |
| `advance_watermark` | `starter` | 60s | 3 |
| `open_run`, `migrate` | `starter` | 120s / 300s | 3 |
| `backfill` | `standard` | 28800s | **none** |
| `fetch_backfill_slice` | `starter` | 6000s | 3 |

`run_sync` disables retries deliberately. Retrying an orchestrator re-executes it
from the top with no memory of the prior attempt's children, which turns a timeout
into a silent duplicate fan-out. A failure should be terminal and visible to the
trigger instead. It's a non-obvious call that readers otherwise "fix" — there's a
comment saying so in `main.py`.

`fetch_slice` runs on `starter` because it is I/O-bound on the source API.
Per-task instance sizing is a Workflows feature, and this is a case where the
smaller plan is also the correct choice: eight of them run at once.

## Repo layout

```
main.py                  Workflows app, task registration, run_sync DAG
config.py                validated runtime configuration
db.py                    connection helper, transaction context manager
tasks/
  fetch.py               fetch_slice: paginate one window, checkpoint each page
  load.py                staging → target upsert
  sql.py                 version-aware staging and target SQL
  state.py               watermark, run, and slice bookkeeping
  migrate.py             idempotent DDL
  backfill.py            checkpointed historical pagination adapter
connectors/
  base.py                Connector protocol, Window, Page, Column
  fake.py                deterministic synthetic source (the default)
  stripe.py              the real worked example
cron/trigger.py          start run_sync, watch to completion
tests/
  test_resume.py         crash on page 47 resumes at 47
  test_upsert.py         replayed old row does not clobber a newer one
  test_watermark.py      watermark never advances past a failed load
  test_windows.py        slices cover the window exactly once
  test_connectors.py     the seam, and Stripe's event-vs-created choice
  test_config.py         unsafe environment values fail fast
  test_backfill.py       resume and lease behavior for historical loads
  test_trigger.py        cron trigger helpers, incl. SDK status drift
  test_end_to_end.py     the whole pipeline against a real Postgres
render.yaml
```

Implementation lives under `tasks/` and `connectors/` as plain functions;
`main.py` only registers tasks and wires the graph. This keeps the Render SDK out
of the unit tests and keeps `main.py` readable as a description of the pipeline.

## Tests

```bash
pip install -r requirements-dev.txt
pytest
```

Most tests need neither Postgres nor the Render SDK: the fetch loop takes its
checkpoint store as a parameter, so `tests/test_resume.py` drives the real resume
logic against an in-memory double.

The tests that execute the actual SQL are skipped unless you give them a scratch
database:

```bash
createdb api_sync_test
TEST_DATABASE_URL=postgresql:///api_sync_test pytest
```

Run those before trusting any change to the upsert. They're the only place the
guard clause is executed rather than inspected.

GitHub Actions runs the complete suite against Postgres 17, plus Ruff's
correctness, modernization, and formatting checks, on every push and pull
request.

## Production notes

**Fan-out width vs. concurrent-run limits.** A workspace has a maximum number of
concurrent task runs. `SYNC_SLICE_COUNT=8` is deliberately modest so one sync does
not starve everything else running in the workspace. Raise it for a wide backfill,
but remember every other workflow shares that ceiling.

**One active run per connector/stream.** `sync_lease` is the serialization
boundary for cron, Dashboard, API, and backfill starts. Every committed page
renews it. The minimum lease duration exceeds every leaf task timeout, so cleanup
only takes ownership after the prior writer can no longer be alive.

**Rate limiting.** `fetch_slice` has no throttle. Eight slices paginating at once
is eight concurrent request streams, which is enough to hit a per-second limit on
many APIs. If yours has one, add the delay or token bucket inside `fetch_page`,
where it belongs — a 429 that reaches the task boundary is handled (raise, retry,
resume from the checkpoint) but it wastes a whole task run to learn something the
connector already knew.

**Secrets.** `STRIPE_API_KEY` and `RENDER_API_KEY` belong in the service
environment or an env group, never in `render.yaml`. Both are marked
`sync: false` there so a Blueprint deploy prompts for them instead of storing
them.

**When to move staging off Postgres.** The staging table keeps the template to one
datastore, which is the right call at these volumes. At high volume the write
amplification of staging every row before upserting it stops being free — that's
the point to stage to object storage and `copy` into the target instead. The seam
is `stage_page_sql` and `load_batch`; nothing else would change.

**One stream per run.** `sync_state` is keyed by `(connector, stream)`, so
multiple streams coexist, but one `run_sync` covers one stream. Run a second
workflow (or pass a different `SYNC_CONNECTOR`) for a second stream rather than
widening the graph.

**Watch out for a source with a non-monotonic change field.** Everything here
assumes `source_updated_at` only moves forward for a given record. If a source
back-dates updates, the upsert guard will reject legitimately newer data. Check
this before trusting a new connector.

## Non-goals

- **Schema inference / automatic DDL from API responses.** The target table is
  explicit; that's a feature, not a gap. Inferred schemas change shape when a
  vendor adds a field.
- **Deletes and tombstones.** Nothing here removes a row that disappeared from the
  source. For sources with deletion events, handle them as a CDC-style extension:
  a `deleted_at` column and a second upsert path.
- **More than one stream per run.** See above.
- **A UI.** The Dashboard's run tree is the UI, which is why every step is its own
  registered task.
