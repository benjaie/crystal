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

Compared with `next` at `4e581ed8d`, the 14 changed ordinary PostGraphile SQL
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

Each checkout runs in 3 fresh Node processes, alternating between checkouts. The
default run uses 25 warm-up requests and 400 timed cached requests per query.
Set `BENCH_STEADY=1` for 400 warm-ups and 3,000 timed cached requests. Both runs
measure cold planning with 60 fresh documents, sample allocations over a
separate 200 requests and measure retained heap over another 400 with GC before
and after. Cold planning excludes parsing, execution and SQL. Cached latency and
throughput include SQL.

On Node 24.11.0 and PostgreSQL 18.6, the fixture had 6 people and 11 posts.
Every query issued 1 SQL statement per request on both revisions. The tables
give the median across processes, with the throughput range in parentheses.

| Selection                 | Revision                  | Cold plan (ms) | Cached request (ms) |  Requests/s (range) | Allocated KiB/request | Retained KiB/400 requests |
| ------------------------- | ------------------------- | -------------: | ------------------: | ------------------: | --------------------: | ------------------------: |
| People, ID and email      | `main` (`ddac981d5`)      |          0.341 |               0.181 | 5,337 (5,085–5,475) |                  85.0 |                       180 |
| People, ID and email      | `stream-v2` (`b579a009b`) |          0.365 |               0.157 | 6,097 (5,975–6,167) |                  80.4 |                        41 |
| People with nested posts  | `main`                    |          0.693 |               0.217 | 4,211 (4,196–4,564) |                 152.6 |                        -4 |
| People with nested posts  | `stream-v2`               |          0.833 |               0.224 | 4,117 (4,111–4,178) |                 159.3 |                        31 |
| Posts, only `hasNextPage` | `main`                    |          0.311 |               0.106 | 8,839 (7,923–8,889) |                  72.5 |                        80 |
| Posts, only `hasNextPage` | `stream-v2`               |          0.304 |               0.095 | 9,824 (9,365–9,863) |                  71.9 |                        90 |

With the longer warm-up and 3,000 cached requests per process:

| Selection                 | `main` requests/s (range) | `stream-v2` requests/s (range) | Throughput change |
| ------------------------- | ------------------------: | -----------------------------: | ----------------: |
| People, ID and email      |       8,932 (8,000–9,334) |            9,577 (9,412–9,581) |             +7.2% |
| People with nested posts  |       5,219 (5,206–5,249) |            5,204 (5,054–5,314) |             -0.3% |
| Posts, only `hasNextPage` |    11,383 (10,843–11,860) |         11,859 (11,365–12,471) |             +4.2% |

Before the ordinary single-page fast path, the default benchmark at `d1953320a`
measured throughput losses of 17%, 18% and 26% respectively. These small local
queries expose executor and SQL overhead. The timing ranges show variation
between processes, and retained heap after GC is especially noisy.
