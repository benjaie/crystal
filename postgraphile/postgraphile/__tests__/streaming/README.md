# Testing incremental connection execution

The [connection query](./connection.graphql) selects up to 25 people and their
posts from the PostGraphile v4 kitchen-sink schema. Seven fragments can each be
skipped or deferred. Nodes and edges have independent stream conditions and
initial counts. The test applies patches in arrival order and compares the
assembled data with ordinary execution of the same selection.

From a built checkout with the PostgreSQL test template, run the suite with
`PGHOST` set for your installation.

```sh
yarn workspace postgraphile test:jest --runInBand streaming/connection
```

- The default suite exercises 128 combinations, small and empty pages, pool
  sizes of 1 and 2, cancellation, and sharing a traversal across delivery
  groups.
- CI also runs the 100,001-row export with the default configuration. To run
  just that test locally, use the command in its name.

  ```sh
  POSTGRAPHILE_STREAM_LARGE=1 yarn workspace postgraphile test:jest --runInBand streaming/connection -t 100,001
  ```

- Set `POSTGRAPHILE_STREAM_SWEEP=all` when running the suite to exercise all
  65,536 combinations at `first: 2`. Failures report the variables and mask.

The SQL assertions distinguish a page shared by two streamed lists from a page
whose edges are needed upfront. They also check the fetch size, batching of
small sibling pages, and which rows are read when only page metadata is needed.
The
[archived forum fixture](../../../../grafast/dataplan-pg/__tests__/queries/conditions/archived-forum-inherited-messages.stream-6.test.graphql)
covers a deferred count independent of the streamed page.

## Checking PostgreSQL page reads

The [small-page export](../queries/v4/streamLoads.test.graphql) applies the
user's offset on the first read and checks the resume keys on the next 3 reads.
A metadata-only lookahead can independently skip to the boundary. For multiple
parents the query applies that offset inside each parent's lateral select. In
the single-parent case the ordered select can do it directly.

On PostgreSQL 18.6, running `explain (analyze, buffers)` on the fixture's
continuation query with 200,000 posts distributed over 2 authors used
`post_pkey` with an index condition of `id > key0`. Both an early boundary
(50,000) and a late boundary (244,000) returned 350 rows. The reads touched 8
and 9 shared buffers respectively.

Compared with `next` at `4e581ed8d`, the 15 changed ordinary PostGraphile SQL
snapshots contain the same statements in a different order. The RBAC fixture
retains its 3 transactions. In `@dataplan/pg`, the ordinary boundary-only
fixtures limit the ordered select directly, and the empty connection fixtures
omit unused reads.

## Ordinary query benchmark

Build both checkouts, prepare the PostgreSQL test template, and run this from
the root of the checkout being measured. The script creates a temporary
database, seeds it from the v4 kitchen-sink fixture and uses it for both
checkouts.

```sh
node postgraphile/postgraphile/scripts/benchmark-ordinary.mjs /path/to/built/main
```

Each checkout runs in 3 fresh Node processes, alternating between checkouts.
Each process warms each query 25 times, times planning with 60 fresh documents
and measures 400 serial cached requests. It samples JavaScript allocations over
a separate 200 requests and measures the change in retained heap across another
400 requests with forced GC before and after. Cold planning excludes parsing,
execution and SQL. Cached latency and throughput include SQL.

On Node 24.11.0 and PostgreSQL 18.6, the fixture had 6 people and 11 posts. Each
query issued 1 SQL statement per request on both revisions. The figures below
are medians of the 3 runs. Parentheses give the throughput range.

| Selection                 | Revision                  | Cold plan (ms) | Cached request (ms) |  Requests/s (range) | Allocated KiB/request | Retained KiB/400 requests |
| ------------------------- | ------------------------- | -------------: | ------------------: | ------------------: | --------------------: | ------------------------: |
| People, ID and email      | `main` (`ddac981d5`)      |          0.337 |               0.174 | 5,553 (5,456–5,648) |                  84.2 |                        49 |
| People, ID and email      | `stream-v2` (`d1953320a`) |          0.368 |               0.209 | 4,630 (4,624–4,857) |                  92.3 |                        42 |
| People with nested posts  | `main`                    |          0.754 |               0.219 | 4,293 (4,247–4,594) |                 153.4 |                       109 |
| People with nested posts  | `stream-v2`               |          0.731 |               0.269 | 3,503 (3,331–3,572) |                 174.9 |                         6 |
| Posts, only `hasNextPage` | `main`                    |          0.298 |               0.114 | 8,495 (8,435–8,985) |                  69.8 |                        80 |
| Posts, only `hasNextPage` | `stream-v2`               |          0.307 |               0.154 | 6,250 (5,612–6,276) |                  78.4 |                       −30 |

The flat, nested and page-info queries lost 17%, 18% and 26% of throughput
respectively. In an allocation profile of the page-info query, the execution
phase loop and promise callbacks both allocated more per request. The largest
median increase in cached request latency was 0.050 ms, for nested posts. These
small local queries make executor overhead visible. Retained heap was noisy
across processes. For example, the page-info runs on `stream-v2` ranged from −31
to +95 KiB after GC.
