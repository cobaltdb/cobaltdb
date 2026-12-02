# CobaltDB v0.7.0 - Feature Status and Working Features Table

> **Updated:** 2026-12-02 (v0.7.0)
> **Tests:** about 8,250 test functions; per-package coverage floors enforced in CI (`scripts/coverage-gate.go`)
> **Readiness:** Production candidate for single-node deployments. The server follows MySQL 8.4's SQL and protocol, tables and indexes are disk-paged B+trees, and explicit transactions take InnoDB-style row locks, so writers to different rows run concurrently; isolation is read committed. See CHANGELOG.md for the v0.7.0 changes.

---

## 📊 Feature Summary

| Category | Status | Description |
|----------|--------|-------------|
| **Core SQL** | ✅ Production-Oriented | SELECT, INSERT, UPDATE, DELETE broadly supported |
| **Transactions** | ✅ Production-Oriented | ACID, read committed isolation, row locks with deadlock detection, SAVEPOINT, XA; single-node scope |
| **Indexes** | ✅ Production-Oriented | Disk-paged B+trees: UNIQUE, composite, functional, invisible, multi-valued; FULLTEXT indexes do not yet accelerate MATCH |
| **Constraints** | ⚠️ Needs Hardening | PK, FK, UNIQUE, CHECK, NOT NULL; composite edge cases need certification |
| **Joins** | ✅ Production-Oriented | INNER, LEFT, RIGHT, CROSS, NATURAL, FULL OUTER |
| **Aggregates** | ✅ Production-Oriented | GROUP BY, HAVING, common aggregate functions |
| **Window Functions** | ✅ Production-Oriented | ROW_NUMBER, RANK, LAG, LEAD, etc. |
| **JSON** | ✅ Production-Oriented | JSON_EXTRACT, JSON_SET, JSON_VALID, operators |
| **Views** | ✅ Production-Oriented | Simple and complex views with aggregates |
| **CTEs** | ✅ Production-Oriented | Non-recursive and recursive CTEs |
| **Triggers** | ✅ Production-Oriented | BEFORE/AFTER/INSTEAD OF, INSERT/UPDATE/DELETE |
| **Stored Procedures** | ⚠️ Needs Certification | CREATE PROCEDURE/CALL paths exist; behavior needs stronger conformance tests |
| **Materialized Views** | ✅ Production-Oriented | CREATE, DROP, REFRESH, QUERY |
| **Full-Text Search** | ✅ Production-Oriented | CREATE FULLTEXT INDEX, MATCH/AGAINST with InnoDB's matching rules (evaluated by scanning live rows) |
| **Table Partitioning** | ✅ Production-Oriented | RANGE, LIST, HASH, KEY and RANGE/LIST COLUMNS partitioning |
| **Security** | ✅ Production-Oriented | RLS, audit, TLS, encryption; audit logs are encrypted, hash-chained, and offline-verifiable; external signing/key rotation remain roadmap |
| **Server** | ✅ Controlled Production Candidate | Native TCP server and MySQL 8.4 wire protocol (TLS, caching_sha2_password/mysql_native_password, multi-statements, prepared statements) |
| **Query Cache** | ✅ Production-Oriented | LRU cache with TTL and invalidation |
| **Query Optimizer** | ✅ Production-Oriented | Cost-based optimization, join reordering |
| **Hot Backup** | ⚠️ Functional | Full and delta backup/restore paths exist; long-running restore drills remain needed |
| **Replication** | ⚠️ Functional | Master-slave replication: row-based from a WAL master, applied by slaves through the engine; no automatic failover |
| **Connection Pool** | ✅ Production-Oriented | Health checks, dynamic sizing |
| **WASM Compilation** | ⚠️ Experimental | Research prototype behind the `wasm_experimental` build tag; not in the default build and not used by the engine |
| **Query Plan Cache** | ✅ Production-Oriented | LRU cache with statistics; engine package coverage needs hardening |

---

## ✅ Broadly Working Features

### 1. Data Manipulation Language (DML)

| Feature | Status | Notes |
|---------|--------|-------|
| `SELECT` | ✅ 100% | All basic features working |
| `SELECT *` | ✅ 100% | All columns |
| `SELECT column` | ✅ 100% | Specific columns |
| `SELECT DISTINCT` | ✅ 100% | Duplicate filtering |
| `SELECT ... AS alias` | ✅ 100% | Column aliases |
| `FROM` | ✅ 100% | Table selection |
| `WHERE` | ✅ 100% | Filter conditions |
| `WHERE AND/OR/NOT` | ✅ 100% | Boolean logic |
| `WHERE IN (...)` | ✅ 100% | List check |
| `WHERE BETWEEN` | ✅ 100% | Range check |
| `WHERE LIKE` | ✅ 100% | Pattern matching (%, _) |
| `WHERE IS NULL` | ✅ 100% | NULL check |
| `ORDER BY` | ✅ 100% | Sorting |
| `ORDER BY ... ASC/DESC` | ✅ 100% | Direction specification |
| `ORDER BY multiple` | ✅ 100% | Multi-column sorting |
| `LIMIT` | ✅ 100% | Result limiting |
| `OFFSET` | ✅ 100% | Skipping |
| `INSERT INTO` | ✅ 100% | Single row insert |
| `INSERT INTO ... VALUES` | ✅ 100% | Multi-row insert |
| `INSERT INTO ... SELECT` | ✅ 100% | Insert with selection |
| `UPDATE` | ✅ 100% | Update |
| `UPDATE ... WHERE` | ✅ 100% | Conditional update |
| `UPDATE ... SET multiple` | ✅ 100% | Multi-column update |
| `UPDATE ... FROM` | ✅ 100% | Update with JOIN |
| `DELETE` | ✅ 100% | Delete |
| `DELETE ... WHERE` | ✅ 100% | Conditional delete |
| `DELETE ... USING` | ✅ 100% | Delete with JOIN |
| `RETURNING` | ✅ 100% | INSERT/UPDATE/DELETE RETURNING * and columns |

### 2. Data Definition Language (DDL)

| Feature | Status | Notes |
|---------|--------|-------|
| `CREATE TABLE` | ✅ 100% | Table creation |
| `CREATE TABLE ... (cols)` | ✅ 100% | Column definitions |
| `CREATE TABLE ... PARTITION BY` | ✅ 100% | RANGE, LIST, HASH, KEY and COLUMNS partitioning |
| `DROP TABLE` | ✅ 100% | Table deletion |
| `DROP TABLE IF EXISTS` | ✅ 100% | Safe deletion |
| `ALTER TABLE` | ✅ 100% | Table modification |
| `ALTER TABLE ADD COLUMN` | ✅ 100% | Column addition |
| `ALTER TABLE DROP COLUMN` | ✅ 100% | Column deletion |
| `ALTER TABLE RENAME` | ✅ 100% | Table renaming with rollback support |
| `ALTER TABLE RENAME COLUMN` | ✅ 100% | Column renaming with rollback support |
| `CREATE INDEX` | ✅ 100% | Index creation |
| `CREATE UNIQUE INDEX` | ✅ 100% | Unique index |
| `CREATE FULLTEXT INDEX` | ✅ 100% | Full-text search index |
| `DROP INDEX` | ✅ 100% | Index deletion |
| `CREATE VIEW` | ✅ 100% | Simple and complex views |
| `DROP VIEW` | ✅ 100% | View deletion |
| `CREATE MATERIALIZED VIEW` | ✅ 100% | Materialized view creation |
| `DROP MATERIALIZED VIEW` | ✅ 100% | Materialized view deletion |
| `REFRESH MATERIALIZED VIEW` | ✅ 100% | Refresh materialized view data |
| `CREATE TRIGGER` | ✅ 100% | BEFORE/AFTER/INSTEAD OF triggers |
| `DROP TRIGGER` | ✅ 100% | Trigger deletion |
| `CREATE PROCEDURE` | ✅ 100% | Stored procedure creation |
| `DROP PROCEDURE` | ✅ 100% | Stored procedure deletion |
| `VACUUM` | ✅ 100% | Database compaction |
| `ANALYZE` | ✅ 100% | Table statistics collection |

### 3. Constraints

| Feature | Status | Notes |
|---------|--------|-------|
| `PRIMARY KEY` | ✅ 100% | Primary key |
| `NOT NULL` | ✅ 100% | NULL value prevention |
| `UNIQUE` | ✅ 100% | Unique value |
| `DEFAULT` | ✅ 100% | Default value |
| `CHECK` | ✅ 100% | Check constraint |
| `FOREIGN KEY` | ✅ 100% | Foreign key |
| `FOREIGN KEY ... ON DELETE CASCADE` | ✅ 100% | Cascade delete |
| `FOREIGN KEY ... ON DELETE SET NULL` | ✅ 100% | NULL assignment |
| `FOREIGN KEY ... ON DELETE RESTRICT` | ✅ 100% | Delete restriction |
| `FOREIGN KEY ... ON UPDATE` | ✅ 100% | CASCADE, SET NULL, RESTRICT, NO ACTION |
| `AUTO_INCREMENT` | ✅ 100% | Auto-increment primary key |

### 4. JOINs

| Feature | Status | Notes |
|---------|--------|-------|
| `INNER JOIN` | ✅ 100% | Inner join |
| `JOIN` (INNER default) | ✅ 100% | Short syntax |
| `LEFT JOIN` / `LEFT OUTER JOIN` | ✅ 100% | Left join |
| `RIGHT JOIN` / `RIGHT OUTER JOIN` | ✅ 100% | Right join |
| `FULL OUTER JOIN` | ✅ 100% | Full outer join |
| `CROSS JOIN` | ✅ 100% | Cross join |
| `NATURAL JOIN` | ✅ 100% | Automatic column matching |
| `NATURAL LEFT JOIN` | ✅ 100% | Natural left join |
| `JOIN ... ON` | ✅ 100% | ON condition |
| `JOIN ... USING` | ✅ 100% | USING (col1, col2) syntax |
| Multiple JOINs | ✅ 100% | Multiple JOINs |
| Self JOIN | ✅ 100% | Self join |

### 5. Aggregates

| Feature | Status | Notes |
|---------|--------|-------|
| `COUNT(*)` | ✅ 100% | Count all rows |
| `COUNT(column)` | ✅ 100% | Count non-NULL |
| `COUNT(DISTINCT)` | ✅ 100% | Count unique |
| `SUM()` | ✅ 100% | Sum |
| `AVG()` | ✅ 100% | Average |
| `MIN()` | ✅ 100% | Minimum |
| `MAX()` | ✅ 100% | Maximum |
| `GROUP BY` | ✅ 100% | Grouping |
| `GROUP BY multiple` | ✅ 100% | Multi-column grouping |
| `HAVING` | ✅ 100% | Group filter |
| `HAVING with aggregates` | ✅ 100% | Aggregate conditions |
| `GROUP_CONCAT()` | ✅ 100% | String aggregation |

### 6. Window Functions

| Feature | Status | Notes |
|---------|--------|-------|
| `ROW_NUMBER() OVER` | ✅ 100% | Row number |
| `ROW_NUMBER() OVER (ORDER BY)` | ✅ 100% | Ordered number |
| `ROW_NUMBER() OVER (PARTITION BY)` | ✅ 100% | Partitioned number |
| `RANK() OVER` | ✅ 100% | Ranking with gaps |
| `DENSE_RANK() OVER` | ✅ 100% | Dense ranking |
| `LAG() OVER` | ✅ 100% | Previous value |
| `LEAD() OVER` | ✅ 100% | Next value |
| `FIRST_VALUE() OVER` | ✅ 100% | First value in partition |
| `LAST_VALUE() OVER` | ✅ 100% | Last value in partition |

### 7. JSON Functions

| Feature | Status | Notes |
|---------|--------|-------|
| `JSON` data type | ✅ 100% | JSON column type |
| `JSON_EXTRACT()` | ✅ 100% | Extract JSON value |
| `JSON_EXTRACT(..., '$.key')` | ✅ 100% | Object path |
| `JSON_EXTRACT(..., '$[0]')` | ✅ 100% | Array index |
| `JSON_SET()` | ✅ 100% | Set JSON value |
| `JSON_REMOVE()` | ✅ 100% | Remove JSON value |
| `JSON_VALID()` | ✅ 100% | JSON validation |
| `JSON_ARRAY_LENGTH()` | ✅ 100% | Array length |
| `JSON_MERGE()` | ✅ 100% | Merge JSON documents |
| `JSON_KEYS()` | ✅ 100% | Get object keys |
| `JSON_TYPE()` | ✅ 100% | Get JSON type |
| `->` operator | ✅ 100% | JSON short syntax |

### 8. Set Operations (UNION/INTERSECT/EXCEPT)

| Feature | Status | Notes |
|---------|--------|-------|
| `UNION` | ✅ 100% | Combines results, removes duplicates |
| `UNION ALL` | ✅ 100% | Combines results, keeps duplicates |
| `INTERSECT` | ✅ 100% | Only rows in both results |
| `INTERSECT ALL` | ✅ 100% | Intersection with duplicates |
| `EXCEPT` | ✅ 100% | Rows in first but not second |
| `EXCEPT ALL` | ✅ 100% | Difference with duplicates |

### 9. String Functions

| Feature | Status | Notes |
|---------|--------|-------|
| `LENGTH()` / `LEN()` | ✅ 100% | String length |
| `UPPER()` | ✅ 100% | Upper case |
| `LOWER()` | ✅ 100% | Lower case |
| `TRIM()` | ✅ 100% | Whitespace trimming |
| `LTRIM()` / `RTRIM()` | ✅ 100% | Left/right trim |
| `SUBSTR()` / `SUBSTRING()` | ✅ 100% | Substring |
| `CONCAT()` | ✅ 100% | Concatenation |
| `CONCAT_WS()` | ✅ 100% | Concat with separator |
| `REPLACE()` | ✅ 100% | String replacement |
| `INSTR()` / `POSITION()` | ✅ 100% | Position find |
| `LIKE` pattern | ✅ 100% | % and _ wildcard |
| `||` concatenation | ✅ 100% | Concatenation in the embedded API; in MySQL protocol sessions `||` is OR unless sql_mode has PIPES_AS_CONCAT |

### 10. Numeric Functions

| Feature | Status | Notes |
|---------|--------|-------|
| `ABS()` | ✅ 100% | Absolute value |
| `ROUND()` | ✅ 100% | Rounding |
| `FLOOR()` | ✅ 100% | Floor |
| `CEIL()` / `CEILING()` | ✅ 100% | Ceiling |
| `MOD()` / `%` | ✅ 100% | Modulo |
| `POWER()` / `POW()` | ✅ 100% | Power |
| `SQRT()` | ✅ 100% | Square root |

### 11. Date/Time Functions

| Feature | Status | Notes |
|---------|--------|-------|
| `CURRENT_TIMESTAMP` | ✅ 100% | Current timestamp |
| `CURRENT_DATE` | ✅ 100% | Current date |
| `CURRENT_TIME` | ✅ 100% | Current time |
| `DATE()` | ✅ 100% | Date extraction |
| `TIME()` | ✅ 100% | Time extraction |
| `DATETIME()` | ✅ 100% | DateTime extraction |
| `STRFTIME()` | ✅ 100% | Formatted date |

### 12. Transactions

| Feature | Status | Notes |
|---------|--------|-------|
| `BEGIN` | ✅ 100% | Begin transaction |
| `BEGIN TRANSACTION` | ✅ 100% | Long syntax |
| `COMMIT` | ✅ 100% | Commit transaction |
| `ROLLBACK` | ✅ 100% | Rollback transaction |
| `SAVEPOINT` | ✅ 100% | Savepoint |
| `RELEASE SAVEPOINT` | ✅ 100% | Release savepoint |
| `ROLLBACK TO SAVEPOINT` | ✅ 100% | Rollback to savepoint |
| Nested transactions | ✅ 100% | Nested transactions |
| ACID compliance | ✅ 100% | Atomic, Consistent, Isolated, Durable |
| MVCC | ⚠️ Partial | Reads see the latest committed data (read committed), except in transactions started `WITH CONSISTENT SNAPSHOT` |
| Row locks | ✅ 100% | Writes in explicit transactions lock rows; `SELECT ... FOR UPDATE` / `FOR SHARE`, `SKIP LOCKED`, `NOWAIT` |
| XA transactions | ✅ 100% | XA START/END/PREPARE/COMMIT/ROLLBACK/RECOVER; prepared branches are not durable across a restart |

### 13. Common Table Expressions (CTEs)

| Feature | Status | Notes |
|---------|--------|-------|
| `WITH` (Non-recursive) | ✅ 100% | CTE support |
| `WITH RECURSIVE` | ✅ 100% | Recursive CTEs |
| Multiple CTEs | ✅ 100% | Multiple CTE definitions |
| CTE with INSERT/UPDATE/DELETE | ✅ 100% | DML with CTEs |

### 14. Views

| Feature | Status | Notes |
|---------|--------|-------|
| Simple Views | ✅ 100% | Basic view support |
| Views with JOINs | ✅ 100% | Views containing JOINs |
| Views with Aggregates | ✅ 100% | GROUP BY, HAVING in views |
| Views with DISTINCT | ✅ 100% | DISTINCT in views |
| Views with Window Functions | ✅ 100% | Window functions in views |

### 15. Triggers

| Feature | Status | Notes |
|---------|--------|-------|
| `BEFORE INSERT` | ✅ 100% | Trigger before insert |
| `AFTER INSERT` | ✅ 100% | Trigger after insert |
| `BEFORE UPDATE` | ✅ 100% | Trigger before update |
| `AFTER UPDATE` | ✅ 100% | Trigger after update |
| `BEFORE DELETE` | ✅ 100% | Trigger before delete |
| `AFTER DELETE` | ✅ 100% | Trigger after delete |
| `INSTEAD OF` (views) | ✅ 100% | Instead of trigger on views |
| `NEW` / `OLD` references | ✅ 100% | Row data in triggers |

### 16. Stored Procedures

| Feature | Status | Notes |
|---------|--------|-------|
| `CREATE PROCEDURE` | ✅ 100% | Procedure creation |
| `CREATE PROCEDURE IF NOT EXISTS` | ✅ 100% | Conditional creation |
| `DROP PROCEDURE` | ✅ 100% | Procedure deletion |
| `DROP PROCEDURE IF EXISTS` | ✅ 100% | Conditional deletion |
| `CALL` | ✅ 100% | Execute procedure |
| Multiple statements | ✅ 100% | Multi-statement procedures |
| Parameters (IN/OUT/INOUT) | ✅ 100% | OUT/INOUT write to the caller's `@var` |
| Compound statements | ✅ 100% | DECLARE, cursors, handlers, IF/CASE/WHILE/REPEAT/LOOP |
| Stored functions | ✅ 100% | `CREATE FUNCTION ... RETURNS` |
| Multiple result sets | ✅ 100% | Each SELECT a procedure runs is a result set of the CALL |

### 17. Table Partitioning

| Feature | Status | Notes |
|---------|--------|-------|
| `PARTITION BY RANGE` | ✅ 100% | Range partitioning |
| `PARTITION BY HASH` | ✅ 100% | Hash partitioning |
| `PARTITION BY LIST` / `KEY` / `RANGE COLUMNS` | ✅ 100% | MySQL's other partitioning forms |
| `VALUES LESS THAN` | ✅ 100% | Range boundary definition |
| `PARTITIONS n` | ✅ 100% | Auto-generated partitions |
| Partition routing (INSERT) | ✅ 100% | Each row routed to its partition |
| Full table scan (SELECT) | ✅ 100% | Scan all partitions |
| Partitioned UPDATE | ✅ 100% | Update across partitions |
| Partitioned DELETE | ✅ 100% | Delete across partitions |

### 18. Full-Text Search

| Feature | Status | Notes |
|---------|--------|-------|
| `CREATE FULLTEXT INDEX` | ✅ 100% | Full-text index creation |
| `MATCH ... AGAINST` | ✅ 100% | InnoDB's rules: natural language mode matches any word, BOOLEAN MODE operators (+ - ~ < > * "phrase"); relevance when a FULLTEXT index covers the columns |
| Inverted index | ⚠️ Partial | Built by CREATE FULLTEXT INDEX but not maintained on writes, so it does not accelerate MATCH (each query reads the live rows) |
| Multi-column search | ✅ 100% | Search across columns |

### 19. Security Features

| Feature | Status | Notes |
|---------|--------|-------|
| **Encryption at Rest** | ✅ 100% | AES-256-GCM encryption |
| **TLS Support** | ✅ 100% | TLS 1.2/1.3 |
| **Audit Logging** | ✅ 100% | JSON/Text format |
| **Row-Level Security** | ✅ 100% | RLS policies with CREATE/DROP POLICY |
| **Authentication** | ✅ 100% | User/permissions |
| **Password Hashing** | ✅ 100% | Argon2id |
| SQL Injection Protection | ✅ 100% | Pattern detection |

### 20. Production Features

| Feature | Status | Notes |
|---------|--------|-------|
| **Circuit Breaker** | ✅ 100% | 3-state breaker with auto-recovery |
| **Retry Logic** | ✅ 100% | Exponential backoff with jitter |
| **Rate Limiter** | ✅ 100% | Token bucket algorithm |
| **Graceful Shutdown** | ✅ 100% | Signal management |
| **Health Checks** | ✅ 100% | /health, /ready, /healthz endpoints |
| **Distributed Tracing** | ✅ 100% | Request ID tracking |

### 21. Enterprise Features

| Feature | Status | Notes |
|---------|--------|-------|
| **Query Result Cache** | ✅ 100% | LRU cache with TTL and table dependency invalidation |
| **Query Optimizer** | ✅ 100% | Cost-based index selection and join reordering |
| **Hot Backup** | ⚠️ Functional | Full-file online backup without stopping the database |
| **Master-Slave Replication** | ⚠️ Functional | Row-based replication applied by slaves (async, sync, full_sync); automatic failover is not implemented |
| **Connection Pooling** | ✅ 100% | Advanced pooling with health checks and dynamic sizing |
| **WASM Compilation** | ⚠️ Experimental | Research prototype behind the `wasm_experimental` build tag |
| **Query Plan Cache** | ✅ 100% | LRU cache for parsed query plans with hit/miss stats |

### 22. WASM Compilation Support

| Feature | Status | Notes |
|---------|--------|-------|
| SQL to WASM Compiler | ⚠️ Partial | Compile selected SELECT/INSERT/UPDATE/DELETE paths to WASM |
| WASM Runtime | ✅ Broad | Execute compiled WASM modules with host functions |
| LEB128 Encoding | ✅ 100% | Variable-length integer encoding for WASM binary format |
| Host Function Registration | ✅ 100% | Database operations as WASM imports |
| Query Result Caching | ✅ Broad | Cache compiled WASM queries |

### 23. Query Plan Cache

| Feature | Status | Notes |
|---------|--------|-------|
| LRU Eviction | ✅ 100% | Least Recently Used eviction policy |
| Statistics | ✅ 100% | Hit rate, access count, evictions |
| Cache Warming | ✅ 100% | Pre-populate with common queries |
| Invalidation | ✅ 100% | Remove specific entries or clear all |
| Top Queries | ✅ 100% | Most frequently accessed queries |

### 24. Vector Support (HNSW)

| Feature | Status | Notes |
|---------|--------|-------|
| `VECTOR` Data Type | ✅ 100% | High-dimensional vector storage |
| HNSW Index | ✅ 100% | Hierarchical Navigable Small World index |
| `CREATE VECTOR INDEX` | ✅ 100% | Create HNSW index on vector columns |
| K-NN Search | ✅ 100% | K-nearest neighbor similarity search |
| Range Search | ✅ 100% | Vector similarity within radius |
| Cosine/Euclidean Distance | ✅ 100% | Vector distance functions |
| Automatic Index Updates | ✅ 100% | Index maintained on INSERT/UPDATE/DELETE |

### 25. Temporal Queries (Time Travel)

| Feature | Status | Notes |
|---------|--------|-------|
| `AS OF SYSTEM TIME` | ✅ 100% | Query historical data at specific timestamp |
| Versioned Rows | ✅ 100% | Automatic row versioning with CreatedAt/DeletedAt |
| Soft Deletes | ✅ 100% | Logical deletion with timestamp marking |
| Backward Compatibility | ✅ 100% | Works with non-versioned legacy data |

### 26. Deadlock Detection & Transaction Management

| Feature | Status | Notes |
|---------|--------|-------|
| Deadlock Detection | ✅ 100% | Row lock waits that close a cycle fail with MySQL error 1213 and the transaction is rolled back, as in InnoDB (`pkg/catalog/catalog_row_locks.go`); the separate wait-for graph in `pkg/txn` is not wired in |
| Lock Wait Timeout | ✅ 100% | Row lock waits end after 50 s (error 1205), or the session's `innodb_lock_wait_timeout` |
| Transaction Timeout | ✅ 100% | Per-transaction timeout enforcement |
| Transaction Metrics | ✅ 100% | Real-time monitoring via HTTP endpoint |
| Savepoints | ✅ 100% | Partial rollback within transactions |

### 27. Schema & Data Export/Import

| Feature | Status | Notes |
|---------|--------|-------|
| `SaveData(dir)` | ✅ 100% | Export schema + data as JSON files |
| `LoadSchema(dir)` | ✅ 100% | Load table definitions from JSON |
| `LoadData(dir)` | ✅ 100% | Load row data from JSON files |

---

## 📈 Tests

About 8,250 test functions: unit tests under `pkg/`, cross-package and
MySQL-protocol tests under `integration/`, benchmarks and large end-to-end
suites under `test/`. `make test-coverage` writes a coverage profile, and the
coverage gate (`scripts/coverage-gate.go`, run in CI) fails a package whose
number of covered statements drops below its recorded floor.

---

## 🎯 Production Usage Recommendations

### ✅ Safe to Use in Controlled Single-Node Deployments

1. **Basic CRUD** - SELECT, INSERT, UPDATE, DELETE
2. **Transactions** - BEGIN/COMMIT/ROLLBACK with ACID compliance
3. **Indexes** - B+Tree, UNIQUE, composite, FULLTEXT
4. **Constraints** - PK, FK, NOT NULL, UNIQUE, CHECK, AUTO_INCREMENT
5. **Joins** - INNER, LEFT, RIGHT, CROSS, NATURAL, FULL OUTER
6. **Aggregates** - GROUP BY, HAVING, COUNT, SUM, AVG, MIN, MAX
7. **Window Functions** - ROW_NUMBER, RANK, LAG, LEAD, FIRST_VALUE, LAST_VALUE
8. **JSON** - JSON_EXTRACT, JSON_SET, JSON_REMOVE, JSON_VALID, operators
9. **CTEs** - Non-recursive and recursive WITH clauses
10. **Views** - Simple and complex views with aggregates
11. **Triggers** - BEFORE/AFTER/INSTEAD OF on INSERT/UPDATE/DELETE
12. **Stored Procedures** - CREATE PROCEDURE and CALL paths exist; use with conformance tests for your workload
13. **Materialized Views** - CREATE, DROP, REFRESH, QUERY
14. **Full-Text Search** - MATCH/AGAINST with InnoDB's matching rules (full scan, not index-accelerated)
15. **Table Partitioning** - RANGE, LIST, HASH, KEY partitioning
16. **Security** - Encryption, TLS, Auth, RLS, Audit Logging
17. **Production-Oriented Features** - Circuit Breaker, Retry, Rate Limiter, Health Checks
18. **WASM Compilation** - Experimental research prototype, built only with the `wasm_experimental` tag
19. **Query Plan Cache** - LRU cache for parsed query plans with statistics
20. **Vector Search** - HNSW indexes for high-dimensional similarity search
21. **Temporal Queries** - Time travel with AS OF SYSTEM TIME

---

## 📝 Notes

- All tests pass: `go test ./...`
- Coverage report: `go test ./pkg/... -coverprofile=coverage.out`
- Race detector: `go test -race ./...` (recommended on Ubuntu)
- Benchmark: `go test -bench=. ./test/...`
- Core SQL features are broadly covered; replication, true incremental backup chains, and some WASM compiler paths should be treated as advanced/experimental until hardened further.

---

**Version:** v0.7.0
**Date:** 2026-12-02
