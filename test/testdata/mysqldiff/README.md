# MySQL 8.4 differential baseline

The baseline (P01, task #7 of `docs/agents/mysql-8.x-compatibility-roadmap.md`)
runs the cases in `mysql84_baseline.json` against a fresh MySQL 8.4 server and a
freshly built `cobaltdb-server`, then compares what each one does.

```bash
make mysql-diff-84
# keep the full JSON report (observations of both servers, metadata):
MYSQLDIFF_REPORT=$PWD/mysqldiff-report.json make mysql-diff-84
```

The target runs `go test -tags mysqldiff -run '^TestMySQLDifferential$' -v ./test/`
in a `systemd-run` scope (MemoryMax=6G, no swap) when one is available. Without the
`mysqldiff` build tag the live test is not compiled. The default suite
(`go test ./test/`) runs only the comparator's unit tests
(`test/mysqldiff_test.go`), which need no Docker.

## What a run does

1. It loads and validates the fixture. A case without an owning task, a step
   without an expectation, a query step without an order rule, a successful
   exec step without affected rows, or a pinned difference with only one side
   is refused.
2. It starts a uniquely named container (`cobaltdb-mysqldiff-<random>`, label
   `cobaltdb.mysqldiff=1`, 1.5 GiB memory, 2 CPUs, port published on 127.0.0.1
   only, `TZ=UTC`, `--pull=never`). It waits for the final server, which logs
   `ready for connections` with `port: 3306`; the entrypoint's initialization
   server logs `port: 0`. It then pings the server. At the end the container
   is removed with its anonymous `/var/lib/mysql` volume (`docker rm -f
   --volumes`), and the run fails if that volume survives. Set
   `MYSQLDIFF_KEEP` to keep both.
3. It builds `cmd/cobaltdb-server` from the working tree into a temporary
   directory. The server runs with default SQL settings on loopback ports, with a
   fresh data directory and `-memory-limit 1G`.
4. It creates database `parity_probe` on both servers and records each server's
   metadata: `VERSION()`, `VERSION_WITH_UPDATE()`, `@@sql_mode`, character sets
   and collations, time zones, isolation, autocommit and more. A value a server
   lacks is recorded as an error. MySQL must report a `VERSION()` starting with
   `8.4.` and must report `VERSION_WITH_UPDATE()`.
5. It runs every case on fresh connections (`USE parity_probe`), MySQL first and
   then CobaltDB, through `github.com/go-sql-driver/mysql` with the same DSN
   parameters on both: `collation=utf8mb4_0900_ai_ci&tls=false`, and no
   `clientFoundRows`, so affected rows count changed rows.

For each step a run records:

- the server error: numeric code, SQLSTATE and message;
- for query steps, the column names, column type names and rows. Rows are read
  as raw bytes, so NULL, `''` and `'NULL'` stay distinct;
- for exec steps, the affected rows;
- `SHOW WARNINGS` on the same connection, run straight after the statement
  (diagnostic statements do not clear the diagnostics area:
  https://dev.mysql.com/doc/refman/8.4/en/show-warnings.html). The Go driver does
  not expose the OK packet's warning count, so the list is read explicitly.

The comparison checks error codes and SQLSTATEs, columns, types, rows (`ordered`
in order, `unordered` as multisets with duplicates kept), affected rows, and
warning levels and codes in order. Messages are recorded in the report but not
compared.

## Fixture format

Each case has a stable `id`, an owning `task` and its `steps`. A step has `sql`,
an optional `conn` (`a`, the default, or `b`), an optional `kind` (`query` or
`exec`; by default it follows the first keyword), `order` for query steps, an
optional `timeout_ms` (default 15 s), and exactly one of:

- `expect`: both servers must match it and must match each other;
- `mysql` + `cobaltdb`: a pinned difference. Each server must match its own
  expectation, and the two observations must differ.

An expectation lists `error` (`code`, `sqlstate`), `rows` (JSON `null` is SQL
NULL), `affected`, `warnings` (`level`, `code`) and optionally `columns`. Absent
rows or warnings mean none.

Steps run one at a time. Each step goes to its connection's goroutine, and the
next step starts only after it finishes. This is the barrier that orders the
two-connection isolation case. A step that does not finish within its timeout
plus 5 s ends the case, and the remaining steps count as missing evidence.

## Failures

The test fails, so `make` exits nonzero, on any of these:

| Finding | Meaning |
| --- | --- |
| `unexpected-difference` | an `expect` step behaved differently on the two servers |
| `expectation-mismatch` | a server's observation differs from what the fixture pins for it |
| `unexpected-convergence` | a pinned difference was not observed (CobaltDB now matches MySQL: update the fixture and close the gap in its task) |
| `missing-evidence` | a step, its affected rows or its warnings were not recorded |
| `infrastructure` | timeout, lost connection or driver failure |

Every finding names its case ID and step. Setup failures (Docker, image, build,
readiness, version) fail the test with an `INFRA:` message. Fixture errors fail
with a `FIXTURE:` message.

## Environment

| Variable | Default |
| --- | --- |
| `MYSQLDIFF_IMAGE` | `docker.io/library/mysql@sha256:dda33f32f0a2dce4cdbf3ffc3ea4db2a99d8f3fa4f22ad41986995f5b9fa46e5` (MySQL 8.4.13, `VERSION_WITH_UPDATE()` 8.4.13.1). It must be present locally: `docker pull` it first. For offline runs, give a local image ID, e.g. `sha256:a0225d1ea6631c8bc2385dc4c2faba17bbf1834ecf369e1659a9a382bd8d5dd7` (the 8.4.13.0 image of the roadmap's original observations). |
| `MYSQLDIFF_FIXTURE` | `testdata/mysqldiff/mysql84_baseline.json` (relative to `test/`) |
| `MYSQLDIFF_VERSION_PREFIX` | `8.4.` |
| `MYSQLDIFF_REPORT` | unset; a path to write the JSON report to |
| `MYSQLDIFF_KEEP` | unset; set it to keep the MySQL container and its data volume for inspection (remove them with `docker rm -f --volumes <name>`) |

Task #8 adds MySQL 8.0 and intermediate versions.
