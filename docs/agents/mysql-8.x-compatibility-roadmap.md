# MySQL 8.x compatibility roadmap

## Reference and scope

MySQL Community Server 8.4 LTS is the primary comparison target. P01 ran pinned MySQL 8.4.13.1 and 8.0.46 references. The initial comparison below used MySQL 8.4.13.0. The version matrix records live observations for the two pinned references and identifies 8.1 through 8.3 entries as source-reviewed. [Oracle's 8.4 changes since 8.0](https://dev.mysql.com/doc/refman/8.4/en/mysql-nutshell.html)

The first milestones target SQL correctness, schema constraints, transaction semantics and migration through the Classic MySQL protocol. Evaluate MySQL operations and infrastructure interoperability as separate product milestones. The proposed compatibility profile applies to new standalone configurations. Model behavior changes on existing database files, application queries and embedded Go callers before choosing rollout defaults.

CobaltDB already has Classic protocol support for text and binary prepared queries, TLS, caching SHA-2, session reset, multi-result procedures, local file import and numerous ORM fixtures. Use these as regression coverage as each difference is addressed. [Existing compatibility coverage](../MYSQL_COMPATIBILITY.md)

## Live comparison

The CobaltDB executable was rebuilt from the local working tree at HEAD `6ddef20d` with Go 1.26.10, and reported `8.4.6-CobaltDB` over the wire. The tree contained pre-existing local changes. Both servers used disposable databases and the same MySQL CLI, with default CobaltDB SQL settings and no explicit collation or multi-database override. The MySQL image digest was `sha256:a0225d1ea6631c8bc2385dc4c2faba17bbf1834ecf369e1659a9a382bd8d5dd7`. In the two-session test both connections and the interleaved update completed successfully.

| Difference | MySQL 8.4.13 | CobaltDB | Task |
| --- | --- | --- | --- |
| Ambiguous aggregate `SELECT label, COUNT(*) FROM grouping_probe` | 1140 / 42000 | Returned `one, 2` | #9 |
| Unique key `UNIQUE KEY u(s(3))`, two distinct strings starting with `abc` | Second insert returned 1062 / 23000. One row remained. | Both inserts succeeded. Two rows remained. | #10 |
| Two nested scalar subqueries referencing outer `id` unqualified | Returned 1 and 2. | 1054 / 42S22 | #11 |
| `INTEGER` write of 2147483648 | 1264 / 22003 | Stored and returned the value. | #12 |
| Default collation and stored `a` matched by `s = 'A'` | `utf8mb4_0900_ai_ci`, one match | `utf8mb4_bin`, zero matches | #13 |
| Read an unqualified table name from a second schema | 1146 / 42S02 | Returned two rows from the shared namespace under standalone defaults. | #14 |
| Plain repeat reads across a second connection's committed update | `REPEATABLE-READ`, both reads returned `one`. | `READ-COMMITTED`, the second read returned `changed`. | #15–18 |
| `performance_schema.threads` query | Returned true for `COUNT(*) > 0`. | 1146 / 42S02 | #22 |
| `ST_Union` of two adjacent Cartesian line strings | Returned a MULTILINESTRING. | 1305 / 42000 | #28 |

The valid aggregate that groups by the primary key returned the same results on both servers. Both servers accepted `SET NAMES sjis` and reported `sjis` for client and result settings. That observation verifies session variable behavior only. The existing codec implements latin1 conversion. Other legacy encodings require byte-level round-trip coverage. [Charset source](../../pkg/protocol/mysql_charset.go) [MySQL character sets](https://dev.mysql.com/doc/refman/8.4/en/charset-mysql.html)

### Reproducing the live cases

Run against separate, fresh instances. The MySQL CLI batch can use `--force` to collect the expected SQL errors, with explicit assertions on the errors and results because the client's exit code alone is insufficient.

```sql
CREATE DATABASE parity_probe;
USE parity_probe;
SELECT VERSION(), @@transaction_isolation, @@collation_server;
CREATE TABLE grouping_probe (id INT PRIMARY KEY, label VARCHAR(20));
INSERT INTO grouping_probe VALUES (1,'one'), (2,'two');
SELECT label, COUNT(*) FROM grouping_probe;
SELECT label, COUNT(*) FROM grouping_probe GROUP BY id ORDER BY id;
SELECT (SELECT (SELECT id)) AS deep_id FROM grouping_probe ORDER BY id;
CREATE TABLE ints (i INTEGER);
INSERT INTO ints VALUES (2147483648);
SELECT i FROM ints;
CREATE TABLE prefixes (s VARCHAR(20) COLLATE utf8mb4_bin, UNIQUE KEY u(s(3)));
INSERT INTO prefixes VALUES ('abc-one');
INSERT INTO prefixes VALUES ('abc-two');
SELECT COUNT(*) FROM prefixes;
CREATE TABLE default_text (s VARCHAR(20));
INSERT INTO default_text VALUES ('a');
SELECT COUNT(*) FROM default_text WHERE s = 'A';
SELECT ST_AsText(ST_Union(ST_GeomFromText('LINESTRING(0 0,1 0)'),
                         ST_GeomFromText('LINESTRING(1 0,2 0)')));
SELECT COUNT(*) > 0 FROM performance_schema.threads;
CREATE DATABASE parity_second;
USE parity_second;
SELECT COUNT(*) FROM grouping_probe;
```

For the transaction case, have connection A run `USE parity_probe; START TRANSACTION; SELECT label FROM grouping_probe WHERE id=1;`. Have connection B commit `UPDATE parity_probe.grouping_probe SET label='changed' WHERE id=1;` with autocommit enabled. Repeat A's SELECT before its COMMIT. Use a synchronization barrier in the automated test.

## P01 · Establish a repeatable comparison (#7–8)

**Audit accepted.** `make mysql-diff-84` and `make mysql-diff-80` each passed 20 of 20 cases with 15 cases containing known differences. The original nine cases retain their expectations on both reference pins. The runner compares text-protocol results and diagnostics. Prepared statements and binary wire metadata remain follow-up coverage. [Runner and version matrix](../../test/testdata/mysqldiff/README.md#mysql-version-matrix-8046-to-84)

Pin both server references and isolate instances, timezone, session initialization, client version and data. Compare values, types and wire metadata, SQLSTATE and numeric errors, ordered rows where order is defined, unordered multisets otherwise, warning counts and affected rows. Record observed differences with an owning task and a fixture. Start with the live cases and existing SQL compatibility corpus. Gate on regressions in the proven surface, surface known differences and report version-specific behavior. Move broader fixture runs to scheduled CI after measuring run cost.

## P02 · Close SQL and schema correctness gaps (#9–14, #32)

| Task | Implementation and exit evidence |
| --- | --- |
| #9 Aggregate validation | Validate SELECT, ORDER BY and HAVING under the session mode. Prove functional dependency from grouped keys, eligible join equalities and single-value predicates. Compare errors 1055/1140, nullable keys, outer joins, ANY_VALUE and relaxed mode, across prepared and streaming paths. [MySQL functional dependency](https://dev.mysql.com/doc/refman/8.4/en/group-by-functional-dependence.html) |
| #10 Unique prefixes | Share prefix extraction and key normalization across DDL, DML, commit validation and rebuilds. Text prefixes count characters and binary prefixes count bytes. Test multi-part keys, NULLs, updates and upserts. Preflight duplicate prefixes before rebuilding, with original rows retained and restart/crash tests. [MySQL column indexes](https://dev.mysql.com/doc/refman/8.4/en/column-indexes.html) |
| #11 Deep correlation | Walk outer scopes while preserving nearest-scope name resolution, shadowing and ambiguity rules. Add scalar, IN and EXISTS cases and qualified-control cases. [MySQL correlated subqueries](https://dev.mysql.com/doc/refman/8.4/en/correlated-subqueries.html) |
| #12 INTEGER | Use MySQL INT semantics for newly created declarations under the approved profile. Preserve 64-bit legacy definitions and offer an explicit BIGINT migration. Compare boundary writes, conversion warnings, ALTER, SHOW CREATE and driver metadata. Reopen legacy data containing values outside the INT range. [MySQL integer types](https://dev.mysql.com/doc/refman/8.4/en/integer-types.html) |
| #13 Collation | Set the MySQL default for fresh compatible schemas. Test case, accents, trailing pads and Unicode normalization across scans, joins, ordering and uniqueness. Retain persisted collations and preflight collisions before any opt-in key migration. [MySQL collations](https://dev.mysql.com/doc/refman/8.4/en/charset-mysql.html) |
| #14 Schema namespaces | Verify the existing `-multi-database` mode with repeated names, qualified access, permissions, metadata and prepared statements. Scope default changes to the approved profile. Provide a preflight that identifies legacy mappings and supported migration paths. |

Prioritize unique prefixes first within the phase because incorrect uniqueness admits data a later MySQL import will reject. Then prioritize aggregate validation and profile changes as separate user-visible behaviors. The baseline pins two additional observations for these tasks. MySQL clips an out-of-range non-strict signed INTEGER write and warns (1264), and CREATE DATABASE reports one affected row where CobaltDB reports zero (#12 and #14).

**Task #10 is audit accepted.** Fresh UNIQUE secondary indexes enforce their declared prefixes. Older whole-value indexes retain their format until an explicit `REINDEX` passes collision preflight and publishes the new indexes. `REPAIR TABLE` and `CHECK TABLE` preserve the existing format. Both pinned references pass all 20 cases with 14 cases containing known differences after the prefix case became a shared expectation. The migration runbook covers failure outcomes and downgrade limits. [Operations runbook](../OPERATIONS_RUNBOOK.md#moving-unique-prefix-indexes-to-prefix-keys)

**Task #11 is audit accepted.** Deep unqualified references match the nearest eligible scope in the verified scalar, IN and EXISTS cases. Ambiguity from statically resolved sources is detected before rows or streamed metadata are emitted, including during binary prepare. The two references each pass 21 cases after adding a separate, pinned scalar result metadata case (#36). Merged USING/NATURAL columns and SELECT alias forward-reference diagnostics remain tracked in #37 and #38. [Nested references and metadata cases](../../test/testdata/mysqldiff/README.md#mysql-version-matrix-8046-to-84)

Task #32 records additional version-sensitive SQL findings from P01, including removed syntax, reserved words, removed variables, non-unique foreign-key targets and FLOAT AUTO_INCREMENT. Split this inventory into parser, session-variable and DDL tasks before implementation. Legacy connector accommodations and previously accepted schemas need an explicit profile decision. [Version-specific findings](../../test/testdata/mysqldiff/README.md#mysql-version-matrix-8046-to-84)

## P03 · Match transaction behavior (#15–18)

1. Extend existing snapshots to pin a consistent read view on the first consistent read under REPEATABLE READ, or immediately for WITH CONSISTENT SNAPSHOT where the reference does so. Test own writes, multi-table reads, secondary indexes, concurrent DDL, savepoints and streaming. Measure snapshot history retention, memory and concurrency with bounded workloads.
2. Bind global, session and next-transaction isolation settings to the effective level. Verify autocommit-off SELECT, transaction flags, pool connection resets and the existing READ COMMITTED path. Enable a new default only after the remaining locking behavior required for that claim passes.
3. Design range/gap/next-key locks by access path, beginning with indexed ranges, including empty ranges, phantom inserts, point lookups, duplicate checks, timeout and deadlock schedules. Preserve the existing lock order and commit/WAL invariants. Split implementation by verified access path.
4. Evaluate remaining SERIALIZABLE and READ UNCOMMITTED semantics as separate slices, including XA and autocommit. The current documented serializable rejection and partial read-snapshot support are the starting points. [MySQL isolation and locking](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html) [Consistent reads](https://dev.mysql.com/doc/refman/8.4/en/innodb-consistent-read.html)

## P04 · Migration, clients and diagnostics (#19–23)

| Task | Implementation and exit evidence |
| --- | --- |
| #19 Charset conversion | Extend the existing codec at statement, prepared parameter, output and metadata boundaries. Start with sjis byte fixtures, then prioritize legacy encodings by actual migrations. Compare valid and malformed input, BLOB preservation, result bytes and dump/restore. [MySQL character sets](https://dev.mysql.com/doc/refman/8.4/en/charset-mysql.html) |
| #20 Authentication defaults | The standalone handshake defaults to mysql_native_password while caching_sha2_password is already implemented. Evaluate making the latter the default for fresh 8.4 configurations, with explicit legacy configuration. Verify CLI, Go and Connector/J handshakes and authenticated TLS. Status: the handshake announces caching_sha2_password by default (a62f17f1; `-mysql-auth-plugin` or `[mysql] mysql_auth_plugin` selects mysql_native_password). Clients may answer with either plugin, and libmysqlclient clients that name their own plugin get an AuthSwitchRequest for it. [MySQL 8.4 authentication changes](https://dev.mysql.com/doc/refman/8.4/en/mysql-nutshell.html) |
| #21 Dumps and ORM workflows | Extend real mysqldump and driver fixtures in both directions. Compare round-tripped data, schema, routines, triggers, events, generated columns and grants where supported. Promote only individually demonstrated tool failures into implementation tickets. [mysqldump reference](https://dev.mysql.com/doc/refman/8.4/en/mysqldump.html) |
| #22 Operational metadata | Back `performance_schema.threads` and later tool-selected views with actual server instrumentation and privilege filtering. Establish monitoring-client coverage and document the supported columns. Status: `threads` and `processlist` list the server's connections. Statement digests are implemented (`pkg/engine/statement_digests.go`, `query.StatementDigest`): `events_statements_summary_by_digest`, `events_statements_histogram_by_digest` and `events_statements_histogram_global` record client statements with MySQL's DIGEST values, digest texts, picosecond timers, histogram buckets and quantiles. The rows reset with TRUNCATE, and `STATEMENT_DIGEST`/`STATEMENT_DIGEST_TEXT` are available. Digests and digest texts match MySQL 8.4 for 532 recorded statements (`pkg/query/testdata/statement_digests.tsv`). Lock time, rows examined, CPU time and the plan counters are not instrumented and read 0. Columns of the information_schema and performance_schema tables read without joins carry MySQL 8.4's result metadata (database, tables, type, length, decimals and flags, generated from a server into `pkg/engine/information_schema_wire.go`); joins over them and SHOW statements do not yet. [Performance Schema](https://dev.mysql.com/doc/refman/8.4/en/performance-schema.html) |
| #23 ICU regular expressions | Expand the documented Go regular-expression subset in small syntax groups. Run Unicode, lookaround, backreference, flags, error and replacement cases on MySQL first. Require bounded execution and cancellation before enabling broader syntax. [MySQL regular expressions](https://dev.mysql.com/doc/refman/8.4/en/regexp.html) |

## P05 · Indexing, DDL and specialist functions (#24–28)

| Task | Implementation and exit evidence |
| --- | --- |
| #24 Index access paths | After #10, implement prefix lookup with predicate recheck and design mixed ascending/descending key encoding. Compare result correctness, SHOW INDEX, EXPLAIN, reopen and WAL replay. Measure access-path improvements separately. Status: prefix lookups with predicate recheck are implemented (`catalog_prefix_lookup.go`: `=`, IN, LIKE prefixes and ranges, only when truncation commutes with the column's folding; EXPLAIN `PrefixRecheck`); descending key encoding remains open, since keys are still indexed ascending. [Descending indexes](https://dev.mysql.com/doc/refman/8.4/en/descending-indexes.html) |
| #25 FULLTEXT | The documented implementation computes matches from current rows while stored postings lack write maintenance. Maintain postings under commit/recovery and backfill existing indexes before using them to filter results. Compare relevance, visibility, rollback, reopen and query/write costs. Status: MATCH now prunes candidates through in-memory postings kept current by a tree write observer (`catalog_fts_postings.go`, a superset rechecked by the WHERE, bounded by `SetFTSPostingsMaxBytes`); they are rebuilt after open and not persisted, and the stored inverted index is still not maintained. [InnoDB FULLTEXT](https://dev.mysql.com/doc/refman/8.4/en/innodb-fulltext-index.html) |
| #26 Partition pruning | Reuse existing partition routing to exclude provably irrelevant partitions. Compare boundary, NULL and parameterized cases and quantify scanned partitions. Status: implemented for SELECT, UPDATE and DELETE over the partitioning column, or KEY ()'s first primary key column (`catalog_partition_pruning.go`: comparisons, IN, BETWEEN, IS NULL, AND/OR; EXPLAIN lists the remaining partitions, `PartitionPrunes` counts it), through monotonic YEAR/TO_DAYS/UNIX_TIMESTAMP expressions, and by routing the points a WHERE leaves the column (`catalog_partition_points.go`: equalities, IN, IS NULL and integer ranges of up to 32 values, so any one-column expression such as LIST (MONTH(d)) or HASH (YEAR(d)) and short HASH/KEY ranges prune). RANGE COLUMNS over several columns prunes by its first column (`pruneRangeColumnsPrefix`); LIST COLUMNS and KEY over several columns route the tuples of the points the WHERE leaves each column (`prunePartitionTuples`); YEAR/TO_DAYS ranges keep `col <` a value's first instant strict (`startsValue`). [MySQL partition pruning](https://dev.mysql.com/doc/refman/8.4/en/partitioning-pruning.html) |
| #27 DDL guarantees | Existing MySQL sessions already implement implicit commit for common DDL. Inventory separately crash atomicity and supported online ALTER ALGORITHM/LOCK guarantees. Compare success, error and concurrent DML behavior before changing any advertised guarantee. [Atomic DDL](https://dev.mysql.com/doc/refman/8.4/en/atomic-ddl.html) [Online DDL](https://dev.mysql.com/doc/refman/8.4/en/innodb-online-ddl-operations.html) |
| #28 Spatial operations | Start with the demonstrated Cartesian line union case, then implement polygon overlays and buffer operations in slices. Compare topology, SRID handling, empty and invalid geometries. Evaluate geographic variants separately. [MySQL spatial operators](https://dev.mysql.com/doc/refman/8.4/en/spatial-operator-functions.html) |

## P06 · Decide native MySQL operations scope (#29–31)

1. Design a durable MySQL-compatible binary log and stable GTIDs on the commit boundary. CobaltDB's documented native replication uses its own row or statement messages. First prove an independently consumable row-event stream, restart and offset handling with `mysqlbinlog` or a named CDC consumer. [MySQL GTIDs](https://dev.mysql.com/doc/refman/8.4/en/replication-gtids.html)
2. Use that result to size MySQL source ingestion, rejoin and GTID auto-position, PITR, and topology/failover as separate products. Validate restart, partial transactions, duplicate delivery, lag and failover under fault injection before offering interoperability. [MySQL binlog PITR](https://dev.mysql.com/doc/refman/8.4/en/point-in-time-recovery-binlog.html)
3. Inventory Classic compression and query attributes, X Protocol, MySQL Shell/AdminAPI, physical InnoDB files/plugins and CobaltDB extensions. Establish which client workflow requires each interface and whether to implement or bridge it. Includes checks for extensions that the compatibility page currently groups with MySQL SQL forms, such as TEMPORARY VIEW and materialized-view syntax. [X Plugin](https://dev.mysql.com/doc/refman/8.4/en/x-plugin-connection-compression.html)

## Acceptance and rollout

- For each closed gap, keep a failing-before/passing-after fixture against the relevant MySQL reference and protect the normal wire and embedded behavior affected by the change.
- Run the relevant focused suite, the Makefile verification gate and appropriate race, crash-replay or workload checks where storage, locking or concurrency change. The auditor independently checks each implementation report.
- Require upgrade evidence for changes to stored type, collation, index encoding or schema namespaces. Test older on-disk files, interruption, reopen and deterministic collision reporting. Approve any irreversible migration or legacy-default change separately.
- A release claim names the tested MySQL versions, clients, fixture surface and open differences. DDL, optimizer and internal storage contracts each get their own measured or observed evidence.
