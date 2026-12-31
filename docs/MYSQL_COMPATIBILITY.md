# MySQL Protocol Compatibility

The server reports itself as MySQL `8.4.6-CobaltDB` (`catalog.MySQLServerVersion`)
and follows MySQL 8.4's SQL semantics; CLAUDE.md documents each rule and the
code that implements it. This page lists the protocol surface covered by
automated tests (`pkg/protocol`, `integration/mysql_*_test.go`) and the
known differences. Treat unlisted behavior as unsupported until it has a
test.

Beyond the in-repo tests, development compares the server side by side with
MySQL 8.4: SQL batches run on both and diffed, the `mysql` 8.4 client and
`mysqldump`, ORM suites (go-sql-driver, mysql2 + Sequelize, Prisma,
TypeORM, Django, SQLAlchemy, Laravel, Rails ActiveRecord, Doctrine,
Hibernate, Connector/J, EF Core with Pomelo), sysbench OLTP, and installs
of real applications (WordPress, Drupal, Joomla, MediaWiki, Nextcloud,
Gitea, Mattermost, Redmine, Moodle, Matomo, PrestaShop, Keycloak, Grafana,
Zabbix and others) whose tables and data are compared with the same install
on MySQL.

## Verified

| Area | Status | Coverage |
|---|---|---|
| Handshake | Supported | Protocol version, server version, connection ID |
| Authentication | Supported | `caching_sha2_password` (default, fast path + full auth over TLS or RSA) and `mysql_native_password` (`ACTIVE` for legacy clients); other client plugins get an AuthSwitchRequest (`-mysql-auth-plugin`) |
| TLS | Supported | `CLIENT_SSL` upgrade with `-tls`, or optional TLS with an auto-generated certificate (`-mysql-auto-tls`) |
| `COM_CHANGE_USER` / `COM_SET_OPTION` | Supported | Re-authentication with a session reset; multi-statement toggle |
| Multi-statements | Supported | `CLIENT_MULTI_STATEMENTS` splits a `COM_QUERY`; `CALL` returns each SELECT as a result set (`CLIENT_MULTI_RESULTS`) |
| `LOAD DATA LOCAL INFILE` | Supported | Content streamed from the client's packets; server-side toggle (`-local-infile`, error `3948`) and stream byte cap (`-max-local-infile-bytes`) |
| `KILL [QUERY]`, `SHOW PROCESSLIST` | Supported | Answered from the server's connections; non-admins see their own |
| Streaming results | Supported | Large text and binary results are sent while the statement runs, not collected first |
| `COM_QUERY` | Supported | Every statement kind, including stored programs, XA, `LOCK TABLES`, `LOAD DATA` |
| Result sets | Supported | Text result rows, column types from declared types (DECIMAL scales, temporal, JSON, BIT, YEAR, UNSIGNED), origin table/column and key flags |
| Errors | Supported | MySQL error codes, SQLSTATEs and messages (1062, 1452, 1213, 1205, 1064 "near ..." text, ...), warnings counted in OK/EOF packets |
| `COM_PING` / `COM_QUIT` | Supported | Liveness and connection shutdown |
| `COM_FIELD_LIST` | Supported | Table column descriptions with SQL type, key, nullability, BLOB, and auto-increment metadata |
| `COM_STATISTICS` / `COM_PROCESS_INFO` | Supported | Basic operational responses |
| `COM_RESET_CONNECTION` | Supported | Clears per-client prepared statement state |
| `COM_STMT_PREPARE` | Supported | Statement IDs, parameter count, result columns typed by declared types (cached per connection) |
| `COM_STMT_EXECUTE` | Supported | Bound scalar parameters for query and exec statements |
| `COM_STMT_EXECUTE` cursor flags | Supported baseline | Read-only cursor flag opens a per-statement cursor for SELECT result sets |
| `COM_STMT_FETCH` | Supported baseline | Fetches binary result rows from the open prepared-statement cursor and closes it after the final row |
| Prepared result rows | Supported | Binary row packets typed by the result's column types |
| `COM_STMT_CLOSE` / `COM_STMT_RESET` | Supported | Statement lifecycle |
| `COM_STMT_SEND_LONG_DATA` | Supported | Chunked prepared TEXT/BLOB parameters |
| Go `database/sql` driver | Supported | `github.com/go-sql-driver/mysql` queries, prepared statements, transactions |

## Prepared Statement Parameters

`COM_STMT_EXECUTE` currently decodes these binary parameter types:

| MySQL type | CobaltDB value |
|---|---|
| `NULL` | `nil` |
| `TINY`, `SHORT`, `LONG`, `INT24`, `LONGLONG`, `YEAR` | `int64` or `uint64` |
| `FLOAT`, `DOUBLE` | `float64` |
| `DATE`, `NEWDATE` | `YYYY-MM-DD` string |
| `DATETIME`, `TIMESTAMP` | `YYYY-MM-DD HH:MM:SS[.ffffff]` string |
| `TIME` | `[H]HH:MM:SS[.ffffff]` string |
| `DECIMAL`, `NEWDECIMAL`, `VARCHAR`, `VAR_STRING`, `STRING` | `string` |
| `TINY_BLOB`, `BLOB`, `MEDIUM_BLOB`, `LONG_BLOB`, `JSON` | `string` |

The first execute packet must send parameter type metadata. Later execute
packets may reuse the cached parameter types for the same prepared statement.

## Verified SQL Forms

These MySQL SQL forms are covered by parser and engine regression tests:

| SQL form | Status | Coverage |
|---|---|---|
| `INSERT INTO t DEFAULT VALUES` | Supported | Inserts a row using column defaults and auto-increment values |
| `SELECT ALL ...`, `COUNT(ALL col)`, `SUM(ALL col)` | Supported | `ALL` is accepted as the default select/aggregate quantifier |
| `CREATE OR REPLACE VIEW v AS SELECT ...` | Supported | Existing view definitions are atomically replaced and transaction rollback restores the prior definition |
| `CREATE TEMPORARY VIEW v AS SELECT ...` | Supported baseline | Session-local view metadata is queryable in the current DB handle and not persisted across reopen |
| `CREATE VIEW v (col, ...) AS SELECT ...` | Supported | View column lists override SELECT item names for projection metadata, alias lookup, and persisted view reload |
| `REFRESH MATERIALIZED VIEW CONCURRENTLY mv` | Supported baseline | `CONCURRENTLY` is accepted and uses the existing atomic materialized-view refresh path |
| `GROUP_CONCAT(expr ORDER BY ... SEPARATOR sep)`, `GROUP_CONCAT(expr, sep)` | Supported | MySQL ordering, separator syntax, and comma separator form use the requested delimiter |
| `aggregate(...) FILTER (WHERE predicate)` | Supported | Row-level aggregate filters are applied before aggregate DISTINCT/order/reduction, including window aggregate frames |
| `FROM t INDEXED BY idx`, `FROM t NOT INDEXED` | Supported baseline | SQLite-style table index hints are parsed; `INDEXED BY` is carried into plan hints and `NOT INDEXED` suppresses automatic index hints |
| `FROM (SELECT ...)` | Supported baseline | Anonymous derived tables receive an internal execution alias when the query omits one |
| `JSON_ARRAYAGG(expr)`, `JSON_OBJECTAGG(key, value)` | Supported | Aggregates rows into JSON array/object strings, preserving SQL NULL as JSON null |
| `MIN(a, b, ...)`, `MAX(a, b, ...)` | Supported | Multi-argument calls are evaluated row-wise as scalar functions; single-argument calls remain aggregates |
| `SELECT alias.* FROM ...` | Supported | Qualified star expands only the referenced table or alias |
| `INSERT INTO t SET col = expr [, ...]` | Supported | Normal insert path, omitted-column defaults |
| `INSERT IGNORE INTO t ...` | Supported | Primary-key and unique-key conflicts are skipped; non-conflicting rows insert normally |
| `REPLACE [INTO] t ...` | Supported | Primary-key and unique-key replacement via insert conflict replace |
| `INSERT OR ROLLBACK/ABORT/FAIL INTO t ...` | Supported baseline | `ABORT` and `FAIL` use normal constraint-error abort behavior; `ROLLBACK` rolls back the active transaction when an insert conflict/error occurs |
| `INSERT LOW_PRIORITY/HIGH_PRIORITY/DELAYED ...`, `REPLACE LOW_PRIORITY/DELAYED ...` | Supported | MySQL scheduling modifiers are accepted and ignored for embedded execution |
| `SHOW COLUMNS IN t`, `SHOW INDEXES IN t`, `SHOW KEYS IN t` | Supported | `IN` is accepted as a MySQL synonym for `FROM` in metadata SHOW statements |
| `MATCH(cols) AGAINST('term' IN BOOLEAN MODE)`, `MATCH(cols) AGAINST('term' IN NATURAL LANGUAGE MODE)` | Supported | InnoDB's matching rules (natural language mode matches any word; boolean operators `+ - ~ < > * "phrase" ()`) and InnoDB's relevance when a FULLTEXT index covers the columns; every row is read, the index does not speed matching |
| `CREATE TEMPORARY TABLE ...` | Supported | Session-scoped: other sessions do not see them, they shadow a base table of the same name, and they are dropped when the connection ends |
| `CREATE COLLECTION c`, `DROP COLLECTION [IF EXISTS] c` | Supported baseline | Collection DDL is persisted in the catalog and participates in normal duplicate/missing-object checks |
| `CALL proc(arg_name => expr, ...)` | Supported baseline | Procedure arguments bind by parameter name, including out-of-order named arguments and validation for duplicate or unknown names |
| `CREATE TABLE t (col TEXT COLLATE name)` | Supported baseline | Column collation modifiers are accepted, stored in table metadata, and emitted by schema dumps |
| `CREATE TABLE t (..., CONSTRAINT name PRIMARY KEY (cols...))` | Supported baseline | The named table-level primary key form is accepted and enforced using the existing primary-key metadata |
| `CREATE TABLE t (..., CONSTRAINT name UNIQUE (cols...))` | Supported baseline | Named UNIQUE constraints are implemented through unique indexes and can be removed with `ALTER TABLE ... DROP CONSTRAINT name` |
| `CREATE TABLE t (col TYPE CONSTRAINT name UNIQUE)` | Supported baseline | Column-level named UNIQUE constraints are represented as named unique indexes and can be removed with `ALTER TABLE ... DROP CONSTRAINT name` |
| `ALTER TABLE t ADD COLUMN col TYPE CONSTRAINT name UNIQUE` | Supported baseline | ADD COLUMN creates the same named unique index used by DROP CONSTRAINT and future duplicate enforcement |
| `CREATE TABLE t (..., CONSTRAINT name CHECK (expr))` | Supported baseline | Named table-level CHECK constraints are persisted, emitted by schema dumps, and enforced on INSERT/UPDATE |
| `CREATE TABLE t (col TYPE CONSTRAINT name CHECK (expr))` | Supported baseline | Column-level named CHECK constraints are accepted, persisted, emitted by schema dumps, and enforced on INSERT/UPDATE |
| `ALTER TABLE t ADD/DROP CONSTRAINT name CHECK (expr)` | Supported baseline | Added CHECK constraints validate existing rows, enforce future INSERT/UPDATE, and roll back with transaction undo |
| `ALTER TABLE t ADD/DROP CONSTRAINT name UNIQUE (cols...)` | Supported baseline | Named UNIQUE constraints are implemented through unique indexes and reject duplicate existing or future rows |
| `ALTER TABLE t ADD/DROP CONSTRAINT name FOREIGN KEY (...) REFERENCES ...` | Supported baseline | Named foreign keys are stored in table metadata, validate existing rows on add, enforce future DML, and preserve ON DELETE/UPDATE actions |
| `CREATE INDEX idx ON t (col(10) DESC, (expr))` | Supported | Prefix lengths and DESC are kept for `SHOW CREATE TABLE` (values are indexed whole and ascending); functional key parts index a hidden generated column |
| `a MOD b` | Supported | MySQL/SQL modulo operator parses to the same arithmetic operation as `%`; `MOD(a,b)` remains supported as a scalar function |
| `~expr` | Supported | Unary bitwise NOT is accepted and evaluated on integer-compatible operands |
| `expr [NOT] GLOB pattern` | Supported | SQLite-style infix GLOB predicates map to the existing `GLOB(pattern, expr)` evaluator |
| `SELECT ... FOR UPDATE/FOR SHARE [OF table] [NOWAIT/SKIP LOCKED]` | Supported | In a transaction, locks the rows returned (joins and aggregates: the base tables' rows behind the result); `NOWAIT` fails with 3572, `SKIP LOCKED` skips rows other transactions hold |
| `UPDATE LOW_PRIORITY t SET ...` | Supported | MySQL scheduling modifier is accepted and ignored for embedded execution |
| `UPDATE t SET (a, b) = (expr1, expr2)` | Supported baseline | Tuple assignment expands to ordinary SET clauses and validates column/value arity |
| `UPDATE target AS alias SET alias.col = ...` | Supported | Target aliases resolve in `SET` and `WHERE` expressions |
| `UPDATE a JOIN b ... SET a.x = ..., b.y = ...` | Supported | Multi-table UPDATE: every SET target table is updated from one join result, each through the single-table path (triggers, constraints, RLS) |
| `UPDATE a, b SET ... WHERE ...` | Supported | Comma joins, as above |
| `DELETE LOW_PRIORITY/QUICK FROM t ...` | Supported | MySQL scheduling/storage modifiers are accepted and ignored for embedded execution |
| `DELETE FROM target AS alias WHERE alias.col ...` | Supported | Target aliases resolve in `WHERE` expressions |
| `DELETE a, b FROM a JOIN b ...` | Supported | Multi-table DELETE: every named target, from one join result |
| `DELETE FROM target USING source JOIN guard ON ... WHERE ...` | Supported baseline | JOIN `ON` predicates are combined with `WHERE` for target-row selection |
| `INSERT ... ON DUPLICATE KEY UPDATE ...` | Supported | Primary key, column-level `UNIQUE`, and unique-index conflicts |
| `VALUES(col)` in `ON DUPLICATE KEY UPDATE` | Supported | Reuses the incoming insert value in update expressions |

## Known Differences

| Area | Behavior |
|---|---|
| Isolation | `REPEATABLE-READ` by default (consistent read views with gap locks, matching MySQL 8.4); `global`, `session` and next-transaction isolation scopes are bound (`READ-COMMITTED` via `-transaction-isolation=READ-COMMITTED`, `SERIALIZABLE` locks reads like InnoDB) |
| `INTEGER` | MySQL 32-bit signed (`-2147483648..2147483647`) and unsigned (`0..4294967295`) range, matching `INT`; use `BIGINT` for 64-bit integers |
| Default collation | `utf8mb4_0900_ai_ci` by default (override via `-default-collation=utf8mb4_bin` for legacy byte-wise comparisons) |
| Schemas | Single shared database namespace by default; pass `-multi-database` for isolated per-database namespaces |
| Full-text | Matching and relevance follow InnoDB; live inverted postings are kept in memory (bounded, not persisted across restarts) and `MATCH` falls back to scanning rows past the limit |
| `ONLY_FULL_GROUP_BY` | Enforced by default in MySQL sessions (`1055`/`1140`) with functional dependency checks |
| Replication | Native replication protocol plus outbound MySQL v4 ROW-format binlog & GTID streaming (`-binlog-dir`, `-server-id`, `COM_BINLOG_DUMP_GTID`, `SHOW BINARY LOG STATUS`, `FLUSH BINARY LOGS`) and inbound GTID pull replication with native TLS 1.2+ (`CHANGE REPLICATION SOURCE TO` with `SOURCE_SSL=1`/`SOURCE_SSL_CA`/`SOURCE_SSL_VERIFY_SERVER_CERT`, `START/STOP/RESET REPLICA`, `SHOW REPLICA STATUS`, persistent `replica.json`, `cobaltdb-cli binlog-apply`/`binlog-sync -ssl`) |
| Spatial | MySQL's internal format, relations, measurements, Cartesian `ST_Union` / `ST_Intersection` / `ST_Difference` / `ST_SymDifference` and `ST_Buffer`; geographic spatial reference systems are refused |
| Character sets | Storage is UTF-8; connection character sets are converted through `pkg/charset` (MySQL 8.4 tables) |
| Window functions | `FROM LAST`, `IGNORE NULLS` and `GROUPS` frames are 1235, as in MySQL |

## Release Checks

```bash
go test ./pkg/protocol -run 'TestHandleStmt|TestPreparedStmt|TestCountPreparedParams' -count=1
go test ./test -run 'TestMySQLPreparedStatementExecuteWithParameters|TestMySQL' -count=1
go test ./integration -run 'TestMySQLGoSQLDriverCompatibility|TestMySQLProtocolE2E' -count=1
go test ./pkg/query -run 'TestParseDeleteMySQLModifiers|TestParseMySQLTargetedDelete|TestParseMySQLUpdateCommaJoin|TestParseMySQLUpdateJoin|TestParseMySQLUpdateJoinTargetAlias|TestParseInsertDefaultValues|TestParseInsertSet|TestParseInsertIgnore|TestParseInsertMySQLPriorityModifiers|TestParseOnDuplicateKeyUpdate|TestParseReplace|TestParseUpdateMySQLLowPriorityModifier|TestParseUpdateTargetAlias' -count=1
go test ./pkg/engine -run 'TestRegression_DeleteTargetAlias|TestRegression_DeleteUsingJoinOnCondition|TestRegression_InsertDefaultValues|TestRegression_InsertSet|TestRegression_InsertIgnore|TestRegression_MySQL.*Modifiers|TestRegression_MySQL.*PriorityModifiers|TestRegression_MySQLTargetedDelete|TestRegression_MySQLUpdateCommaJoin|TestRegression_MySQLUpdateJoin|TestRegression_MySQLUpdateJoinTargetAlias|TestRegression_MySQLUpdateLowPriorityModifier|TestRegression_OnDuplicateKeyUpdate|TestRegression_Replace|TestRegression_UpdateTargetAlias' -count=1
```
