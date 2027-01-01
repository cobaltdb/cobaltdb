# Changelog

All notable changes to CobaltDB will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.22.3] - 2027-01-01

### Added

- **performance_schema statement digests:** `events_statements_summary_by_digest`
  and its histogram tables record each client statement under MySQL 8.4's
  digest (a port of sql_digest.cc, so `DIGEST` values match MySQL's);
  `STATEMENT_DIGEST()`/`STATEMENT_DIGEST_TEXT()` and `TRUNCATE TABLE` of the
  summary tables work.
- **information_schema metadata:** columns of information_schema and
  performance_schema tables read as they are go out with the column metadata
  MySQL 8.4 sends (database, original table, type, length, flags), which
  GUI clients and ORMs inspect.
- **`RENAME TABLE` of views**, as MySQL allows; views keep their creation time
  (`TABLES.CREATE_TIME`) across `CREATE OR REPLACE` and `ALTER VIEW`.

### Fixed

- Character columns holding date-shaped text (`'2024-01-02'` and
  `'2024-01-02 00:00:00'`) compared as equal under byte-wise collations:
  joins paired them, `IN` matched them, and `ORDER BY`, `GROUP BY` and
  `DISTINCT` treated them as ties. They now compare as strings, as in MySQL.
- ENUM and SET columns read through a derived table, a CTE or a join sort by
  member position again, and a set operation keeps the ENUM type only beside
  `NULL` branches, as in MySQL.
- A client that defers its authentication answer to its own plugin
  (libmysqlclient with `--default-auth`, sysbench, 5.7 clients) is switched
  to that plugin instead of failing the handshake.
- `MATCH ... AGAINST` relevance statistics are counted word by word only
  while the postings narrow the rows.

### Performance

- Partition pruning routes the points a `WHERE` leaves (equalities, `IN`
  lists, short integer ranges) the way `INSERT` routes a row, so
  `LIST (MONTH(d))`, `HASH (YEAR(d))` and `RANGE (id DIV 10)` tables prune;
  LIST COLUMNS and multi-column KEY partitioning prune by tuples.
- FULLTEXT postings are built on several workers and held as positions into
  the row keys (about a quarter of the memory), and relevance statistics are
  counted through them: a rare word's relevance query on 1M rows fell from
  13 s to 0.3 s.

### Security

- gosec's new taint rules (G703, G706) are addressed for the CLI's key file
  path and the server's startup error log.

## [0.22.2] - 2026-12-31

### Performance & Memory Bounding

- **`pkg/catalog` Bounded-Memory DDL & `CHECK TABLE`:**
  - Rebuilt `ALTER TABLE ... MODIFY COLUMN` secondary indexes under the shared
    catalog lock so concurrent reads and unrelated table writes are not
    blocked.
  - Spilled index rebuild entries and primary key moves to temporary scratch
    trees instead of holding full rebuild sets in memory.
  - Bounded undo value retention during `MODIFY COLUMN` and `DROP COLUMN`
    rewrites.
  - Compared `CHECK TABLE` index entries in sorted key order to eliminate
    large in-memory hash/set staging during consistency verification.

## [0.22.1] - 2026-12-31

### Performance

- **`pkg/catalog` Online-Friendly DDL Concurrency:**
  - Long-running DDL operations (`CREATE INDEX`, `CHECK TABLE`, schema flush,
    column DDL row rewrites, and `ADD`/`DROP PRIMARY KEY` row and index
    rewrites) now execute under the shared catalog lock and hold back only
    writes targeting their own table instead of blocking concurrent DML on
    unrelated tables.

### Added & Fixed

- **`sdk/go`:** Added `Config.EncryptionKey` support for opening AES-256-GCM
  encrypted databases directly through the Go SDK; fixed `DB.Stats()` to report
  zero connections after `Close()`.
- **`sdk/python`, `sdk/js`, `sdk/java`:** Added PEP 621
  `sdk/python/pyproject.toml` so `pip install -e sdk/python/` works as
  documented, and aligned SDK versions.

## [0.22.0] - 2026-12-30

### Added

- **Native TLS for Inbound MySQL v4 GTID Replication (`pkg/binlog`, `pkg/protocol`, `cmd/cobaltdb-cli`):**
  - Added `ReplicaClientConfig.TLSConfig` with MySQL `SSLRequest` (`CLIENT_SSL`)
    upgrade to TLS 1.2+ before authentication (refusing to downgrade if the
    source does not advertise `CLIENT_SSL`).
  - Enabled `SOURCE_SSL=1`, `SOURCE_SSL_CA='...'`, and
    `SOURCE_SSL_VERIFY_SERVER_CERT=0|1` in `CHANGE REPLICATION SOURCE TO`
    (persisted in `replica.json`).
  - Added `-ssl`, `-ssl-ca`, and `-ssl-verify-server-cert` flags to
    `cobaltdb-cli binlog-sync`.
- **`cmd/cobaltdb-cli` Encryption Support:**
  - Added `-encryption-key-file` (`COBALTDB_ENCRYPTION_KEY_FILE`) across
    interactive/command mode, `binlog-sync`, and `binlog-apply` (accepting raw
    32-byte or 64-hex AES-256 keys).

### Fixed & Performance

- **`pkg/catalog`:** Freed dropped tables', indexes', and partitioned tables'
  pages once no active reader holds them; ran read-only `WITH` (CTE) queries
  under the shared catalog lock for improved read concurrency.
- **`cmd/cobaltdb-server`:** Logged startup failures at `ERROR` level and
  stdlib warnings at `WARN`.

## [0.21.3] - 2026-12-30

### Fixed

- SUM and AVG of DECIMAL values with more than 15 significant digits
  converted every value to a rational and back to text twice per
  addition, to round it to its scale and to learn its scale. A window
  frame summed row by row (ROWS BETWEEN n PRECEDING AND UNBOUNDED
  FOLLOWING over DECIMAL(30,2)) spent most of its time there; such values
  are now read from their canonical text, and a test of 6000-row window
  queries runs in 50 s instead of 85 s.
- An audit round fixed about a hundred defects, each pinned by a
  regression test (`audit_f*_regression_test.go` and named tests next to
  them). DDL is atomic in more cases: CREATE/DROP INDEX, histograms,
  RENAME TABLE/COLUMN and temporary table create, rename and drop are
  undone whole by ROLLBACK, savepoints and failed spills, and a catalog
  reopened after a rollback matches the one before. ON CONFLICT / ON
  DUPLICATE KEY targets, DO NOTHING, RETURNING over skipped, empty or
  generated rows, DROP CONSTRAINT name resolution and the indexes foreign
  keys need (whole parent keys, hidden prefix helpers, parent index drops)
  follow their rules. Transaction completion cleans up after a commit
  panic, a conflict or a deadlock, and a `Tx` bound by a busy caller. The
  binlog reader, writer, applier and GTID sets, the query cache, the
  storage backends (memory capacity, compression, disk pages), the wire
  protocol, the metrics, parallel executor and CSV wrapper, the CLI dump,
  and the Go, JavaScript and Python SDKs each had bounds, type or error
  handling defects fixed.
- Temporary tables leaked disk and memory, and each one made the server
  slower. A session creating a temporary table per request grew the data
  file and the buffer pool by about 16 KiB per table until a restart: DROP
  TEMPORARY TABLE left the pages to the next open. Every CREATE/DROP
  TEMPORARY TABLE also flushed the whole buffer pool, synced the file and
  truncated the WAL, as if it had changed the persistent schema. A
  dropped temporary table's pages are now freed at once, and temporary
  table DDL persists nothing. 1000 create/fill/read/drop cycles took
  150-226 s and grew the file by 16 MB; they now take 12 s, and the file
  stays the same size.
- SUM(DISTINCT x) and AVG(DISTINCT x) of a DECIMAL expression with more
  digits than its scale (a quotient such as 0.1 / b) added the values
  unrounded, and told apart values equal at the scale. MySQL keeps the
  distinct values in a field of x's type, so each is rounded to x's scale
  first: AVG(DISTINCT 0.1 / b) over 949.9 and 33.505244 is 0.001545000 in
  MySQL 8.4, where 0.001544941 was returned.
- A SELECT whose client closed the connection (a client timeout, a pod
  that died) ran to its end: the server noticed only when it wrote the
  result. A client retrying a heavy query left every attempt running, and
  a connection churn drill (16 workers abandoning joins) drove the server
  out of memory in 24 seconds. A read-only statement (SELECT, SHOW,
  DESCRIBE, EXPLAIN, TABLE, VALUES) now stops within about 100 ms of its
  client closing the connection; statements that change data still run to
  their end, as in MySQL.

## [0.21.2] - 2026-12-29

### Added

- **`cmd/cobaltdb-server` & Configuration:** Added `[monitoring] health_tls`,
  `[replication] binlog_dir`, `[replication] server_id`, and `[storage]
  wal_archive_dir` INI keys to `cmd/cobaltdb-server/config.go` and
  `config/cobaltdb.conf` with strict validation and tests.
- **Integration Testing:** Added `integration/hardening_e2e_test.go` covering
  multi-database `1044` privilege enforcement, `SET PASSWORD ... REPLACE`
  verification, `LOAD DATA LOCAL INFILE` server disable (`3948`) & byte cap,
  and `SOURCE_SSL=1` explicit refusal (`1210`) over real MySQL TCP wire.

### Fixed

- A server whose write-ahead log failed kept running and answered every
  statement with an error until someone restarted it; Docker does not
  restart a container whose health check fails. It now stops itself
  within about two seconds and exits with status 1, as InnoDB aborts on
  a failed fsync, so the supervisor's restart policy brings it back and
  the open replays the WAL (disk-full drill: no acknowledged row lost).
  `ProductionConfig.KeepRunningOnDatabaseFailure` keeps the old
  behavior.
- The health endpoints (`/health`, `/ready`, `/healthz`) reported a
  running server healthy whatever its database answered. Once the
  write-ahead log failed (a disk-full drill: a WAL write past the file
  size limit), every statement failed while load balancers kept routing
  to the server. They now answer 503 with the reason, and `/healthz`
  adds a warning while checkpoints fail (the WAL is not cut and grows):
  `DB.HealthCheck` reports a failed WAL and `DB.CheckpointWarning` the
  failing checkpoints.
- A replication slave stopped right after applying a DDL (its schema
  saved, its applied position not yet) received the DDL again on restart
  and failed on it forever ("Duplicate key name", "Table already exists"),
  reconnecting about twenty times a second, until the master restarted
  and sent a snapshot; row entries before an ALTER TABLE in the resent
  window would have been written again over the new column layout. A
  replicated DDL now saves its position with the schema and the slave
  skips entries up to it, and a connection that applies nothing backs off
  as a failed one does.
- A slave applying a snapshot replaced its WAL, buffer pool and catalog
  while the checkpoint, vacuum and analyze jobs and the event scheduler
  read them unlocked (data races; a checkpoint could read the WAL as set
  and then as nil). They now read them under the database lock.
- Opening an encrypted database with the wrong key now says that the key
  is wrong (it said "decryption failed: cipher: message authentication
  failed"), and opening it without a key says that the file is encrypted
  (it said "page is corrupted", which sends an operator to restore a
  backup of a database that is fine).

## [0.21.1] - 2026-12-29

### Added

- **`cmd/cobaltdb-server` & Configuration:** Exposed `-local-infile`,
  `-max-local-infile-bytes`, `-index-advisor`, and `-health-tls` CLI flags,
  matching `[mysql]`/`[server]` INI keys in `config/cobaltdb.conf`
  (`local_infile`, `max_local_infile_bytes`, `index_advisor`), and
  `COBALTDB_LOCAL_INFILE`, `COBALTDB_MAX_LOCAL_INFILE_BYTES`,
  `COBALTDB_INDEX_ADVISOR`, `COBALTDB_HEALTH_TLS` environment overrides;
  synced `config/cobaltdb.conf` and `docs/OPERATIONS_RUNBOOK.md` with v0.21
  defaults (`caching_sha2_password`, `REPEATABLE-READ`, hardening flags, and
  inbound MySQL GTID replication).

### Fixed

- Full scans of a paged table could return no rows while point lookups
  still found them. Deletes that remove a table's oldest rows first, with
  newer rows deleted here and there, can leave the leftmost (or rightmost)
  internal node of the tree with no separators over an empty leaf, when
  its merge with a full sibling does not fit. Scans from the first or last
  key stopped at that leaf, so `COUNT(*)`, `MIN`, `SELECT *` and
  `CHECK TABLE` saw an empty table. Scans now read past it. The rows were
  never lost on disk: databases written by 0.21.0 and earlier read
  correctly again without a migration.
- Schema DDL issued while a hot backup copies the database file now waits
  for the copy to end, as MySQL's DDL waits for its backup lock, instead
  of failing at once ("schema changes are not allowed while a hot backup
  is in progress", now only after five minutes, as error 1205). A DDL that
  began just before a backup no longer fails after its change went live
  with "persist schema: ... page flushing is suspended", which left the
  catalog unwritten until the next checkpoint.
- A paged tree node whose merge with its sibling does not fit now takes
  cells from that sibling instead. Deleting a table's oldest rows first
  could otherwise drain the leftmost internal node to no separators over
  an empty leaf (the shape behind the empty-scan fix above), leaving
  pages that held nothing.

## [0.21.0] - 2026-12-29

### Security & Tooling

- Go toolchain go1.26.12 (fixes the standard library advisories
  GO-2026-7039 and GO-2026-7052) and github.com/klauspost/compress
  v1.20.2 (GO-2026-6865); govulncheck, gosec and golangci-lint are clean,
  and the full test suite passes again.

### Fixed

- LOG(b, x) with a base b <= 0 does not evaluate x, as MySQL's
  Item_func_log: LOG(0, POW(-35, -0.75)) is NULL with warning 3020
  instead of failing with POW's 1690.
- UNIX_TIMESTAMP of a string constant naming no date-time has six
  decimals in string and time contexts, as in MySQL:
  CONCAT(UNIX_TIMESTAMP('abc')) is '0.000000' and
  TIME(UNIX_TIMESTAMP('abc')) '00:00:00.000000' (JSON keeps [0]).
- A TIME value of a hybrid item (MIN/MAX, ANY_VALUE, IFNULL, COALESCE,
  IF, CASE, GREATEST/LEAST, a scalar subquery) in a set operation column
  typed DATETIME is the zero date-time with warning 1292, and a strict
  CREATE TABLE ... SELECT of it fails, as MySQL 8.4 stores such an item
  through its text; it read as a date-time on the statement's day.
- MAKE_SET and ELT convert a binary string argument beside a stronger
  text one, as CONCAT and EXPORT_SET do: MAKE_SET(5, 0x61FF62, CAST(-2
  AS CHAR(2))) is 3854, as in MySQL.
- TIME_TO_SEC reads a NULLIF argument as its integer and an IF/CASE
  through its chosen branch, as the other time functions do:
  TIME_TO_SEC(NULLIF('Ab', NULL)) is 0, as in MySQL (it was NULL).
- A window function returning its integer or YEAR column argument's value
  (MIN/MAX, FIRST_VALUE, LAST_VALUE, NTH_VALUE, LAG/LEAD) is prepared
  with the column's own type (TINY, SHORT, INT24, LONG, YEAR), as MySQL's
  prepare response describes it, and of a YEAR or BOOL column executes
  with MySQL's display length 4.
- STRCMP of a DATE/DATETIME expression and a string constant that names
  no date fails with 1525 as = does, and so does a constant string
  function of deterministic number functions of literals
  (QUOTE(DAYOFWEEK(-1)) is 'NULL'); ADDTIME/SUBTIME of a number or
  string literal report the connection's collation and of a temporal
  value binary, so 0x41 REGEXP ADDTIME(1, 0) is 3995 as in MySQL.
- An integer parameter given an IF/CASE with a string branch reads its
  chosen number branch as a number, as MySQL's val_int does:
  CHAR(IF(NULL, '', 2.5)) is CHAR(3) and LEFT(s, IF(0, 'x', 2.5)) takes 3
  characters (the text '2.5' gave 2); ROUND/TRUNCATE whose digits are an
  IF over a literal condition take the chosen branch's digits as their
  scale (ROUND(1.23456, IF(0, 'x', 2.5)) is 1.235).
- String functions aggregate their arguments' collations as MySQL does
  for their result: CONCAT, CONCAT_WS, EXPORT_SET, ELT, MAKE_SET, IF,
  IFNULL, COALESCE, NULLIF, CASE and GREATEST/LEAST of strings fail with
  1267/1270 when a constant cannot be converted to the winning character
  set (CONCAT(CONVERT('a' USING latin1), '💡')), numbers and NULL listed
  as NUMERIC latin1 and IGNORABLE binary operands; REPLACE, LPAD/RPAD,
  INSERT and SUBSTRING_INDEX of a CONVERT(x USING cs) subject fail with
  3854 for a literal cs cannot hold, and EXPORT_SET converts a binary
  argument beside a stronger text one (3854 when it is no UTF-8).
- A set operation's TEXT column goes out with its branches' longest
  length in characters (TEXT UNION VARCHAR is 1,048,560 bytes in utf8mb4
  results, TINYTEXT 4,080), not a MEDIUMTEXT's; a prepared one holding a
  string function's result past 65,535 bytes is a MEDIUM_BLOB, and an
  ENUM/SET column beside NULLs is prepared as MySQL's ENUM/SET type
  (247/248), as MySQL 8.4 sends them.
- SELECT '' names its column '' (with or without FROM, in set
  operations, derived tables and CTEs; it was column_0 or expr), and
  adjacent string literals are named by the first ('a' 'b' is a), as in
  MySQL.
- Result metadata of TEXT values follows MySQL 8.4: MIN/MAX/ANY_VALUE
  and scalar subqueries of a TEXT column keep the column's BLOB type (four
  times its length ungrouped, MAX(text_col) is 1048560; they were MEDIUM
  or LONG blobs), only table and temporary-table fields carry BLOB_FLAG
  (CONCAT(t, 'x') and GROUP_CONCAT had it), GROUP_CONCAT in a scalar
  subquery stays a LONG_BLOB, JSON_PRETTY is 268435456 bytes, and
  JSON_UNQUOTE, `->>`, JSON_QUOTE, JSON_TYPE, JSON_VALUE and JSON_PRETTY
  carry the BINARY flag. CREATE TABLE ... AS SELECT makes ANY_VALUE or a
  scalar subquery of a TEXT column the type of four times its length
  (TEXT is mediumtext, TINYTEXT varchar(255)) and GROUP_CONCAT in a
  scalar subquery text.
- DATE_ADD, DATE_SUB, ADDDATE, SUBDATE and d + INTERVAL read a NULLIF
  argument as its integer and an IF/CASE through its chosen branch, as
  MySQL's other date functions already did here: SUBDATE(NULLIF(
  '2024-02-29', 0x41), 0) is NULL, as in MySQL (it was 2024-02-29).
- A DATE/DATETIME expression compared with a constant string function
  that names no date fails with 1525 as with a string literal, for OCT,
  BIN, CONV, MD5, SHA1/SHA2, FORMAT, SOUNDEX, TO_BASE64, EXPORT_SET,
  MAKE_SET, CHAR, UNHEX, INET_NTOA, DAYNAME, MONTHNAME and DATE_FORMAT
  of literals (LAST_DAY(1) <> OCT('12x') is "Incorrect DATE value: '14'",
  as in MySQL; it was NULL).
- Regular expression functions read their constant pattern, replacement
  and match type before the subject, as MySQL does when it resolves the
  call: REGEXP_LIKE(LPAD('naïve', 9, X'E282'), NULL) is NULL, not the
  subject's conversion error 3854.
- FIELD compares binary arguments under its character string first
  argument's collation (FIELD('ABC', 0x616263) is 1, as in MySQL; it was
  0), and a binary first argument compares bytes (FIELD(0x616263, s) of a
  case-insensitive s is 0; it was 1).
- A set operation's column types join its branches' types left to right
  whatever the parentheses, as MySQL does (DATE UNION (TIME(2) UNION 'ab')
  is varchar(22), it was varchar(13)); a parenthesized set operation
  branch is combined inside the enclosing one, so its TIME values are not
  widened to date-times when another branch makes the column text; and a
  CREATE TABLE ... SELECT of a set operation column of NULLs only is
  varbinary(0) (it was text).
- A GROUP BY or ORDER BY whose WHERE gives no key range (an OR with a
  side naming no key column, a LIKE starting with a wildcard) leaves ties
  as MySQL's table scan and filesort do, which picks MIN's spelling under
  a case-insensitive collation (MIN(s) was 'A' where MySQL gives 'a').
- An INTEGER column IN a list holding a string that is no number reads
  the column's index by the string's leading number ('a' is 0), as MySQL
  does, so rows come in index order (a DOUBLE sum's last digits); a list
  of constant strings compared with a number warns once per string, as
  MySQL converts it before reading rows (it warned once per row).
- SEC_TO_TIME, TIME and MAKETIME of a DECIMAL value past BIGINT keep its
  scale when clamped (SEC_TO_TIME(IF(c, 0.1, 18446744073709551615)) is
  838:59:59.0, as in MySQL; it was 838:59:59).
- GREATEST and LEAST end at a NULL argument without evaluating the rest,
  as MySQL does: GREATEST(NULL, POW(-0.75, 2.5)) is NULL, not error 1690,
  and an argument after the NULL raises no warning.
- LAG/LEAD with a default have MySQL's type of the column and the default
  together: LAG(double_col, 1, 0) is a DOUBLE (it was BIGINT), a string
  default makes a VARCHAR of the longer length (of a VARCHAR(10), CHAR,
  DATE or INT column: VARCHAR(10), VARCHAR(3), VARCHAR(10), VARCHAR(11);
  they were VARCHAR(16383)); MIN/MAX/FIRST_VALUE/LAST_VALUE/NTH_VALUE
  OVER (...) of a DOUBLE column have its length 22.
- Integer expression results carry MySQL's display lengths in text and
  prepared result metadata (they were all 20): an expression's decimal
  precision plus a sign position (1 is 2, v + 1 of an INT 12, v * v 21,
  -t of a TINYINT 4), 21 for bit operations, COUNT, SIGN, CAST AS
  SIGNED/UNSIGNED, CEIL/FLOOR/ROUND/TRUNCATE and the ranking windows,
  MySQL's lengths for integer functions (LENGTH 10, MONTH 3, JSON_LENGTH
  21) and the longest branch's for IF, CASE, IFNULL, COALESCE, GREATEST
  and LEAST (IF(v, 1, 0) is 2). JSON expressions are sent 4294967292
  long and JSON columns with the binary character set, as MySQL sends
  them; GROUP_CONCAT past 512 characters is a LONG_BLOB sized from
  group_concat_max_len (65,536 for 1024). IF/CASE/COALESCE of an INT
  UNSIGNED column and a signed value is an int (IF(c, u, -1), COALESCE(u,
  0); it was DECIMAL(21,0) or BIGINT), and of a BIGINT column a bigint.
- Column metadata follows MySQL's for hybrid temporal results and
  prepared statements: MIN/MAX, IFNULL, GREATEST, ANY_VALUE and scalar
  subqueries of a DATE/DATETIME/TIME value are sent with the result
  character set and its byte length (MAX(date_col) is utf8mb4, 40), and
  a COM_STMT_PREPARE response describes the statement before MySQL plans
  a temporary table (a grouped MAX(datetime_col) is such a string item,
  a grouped or window COUNT(*) is flagged BINARY), with the result
  collation and lengths of character_set_results. Hexadecimal literals
  are UNSIGNED with 0 decimals, computed CHAR/ENUM, BLOB and GROUP_CONCAT
  results and rolled-up string columns have decimals 31, and
  PERCENT_RANK, CUME_DIST and STD/VARIANCE windows are DOUBLE in prepare
  responses (they were VARCHAR), as are JSON_OVERLAPS (BIGINT) and
  arithmetic on a string function's result (0.1 - CONCAT(a) is a
  DOUBLE). A computed DOUBLE is sent 23 long (a DOUBLE column and MAX of
  one 22), set operations' prepared columns are MySQL's type holders (a
  DATETIME column is a utf8mb4 string item), and a prepared SELECT
  without FROM no longer fails because a value would fail when it runs
  (QUOTE(X'E282')).

## [0.20.1] - 2026-12-28

### Security, Durability & Tooling

- **`pkg/storage` & `pkg/txn`:** Preserved pending transactions across WAL
  archive segment boundaries in `ReplayWALArchive`; streamed rollback journal
  recovery with a single reusable buffer (eliminating O(modified-bytes) RAM
  spikes during crash recovery); aligned `TransactionManager.GetCurrentVersion`
  with `*Manager` and added compile-time interface assertions.
- **`pkg/auth` & `pkg/server`:** Added account lockout and constant-cost decoy
  Argon2id hashing to `ValidateCredentials` (closing brute-force and username
  timing enumeration); fixed `Lifecycle.setupSignalHandling` goroutine and
  `os/signal` registration leak; added optional TLS (`HealthTLSConfig`) to the
  health/metrics/admin HTTP server.
- **`cmd/cobaltdb-server`, `cmd/cobaltdb-migrate` & `cmd/cobaltdb-bench`:**
  Added configurable `-server-id` (`COBALTDB_SERVER_ID`) for MySQL binlog
  replication and graceful `pprof` HTTP server shutdown; enabled
  `migrate down -version 0` and aligned `create` header comments with
  timestamp versions; drained `SELECT` rows and added error/bounds checks in
  `cobaltdb-bench`.
- **CI & Java SDK:** Added `govulncheck` + `gosec` `security` job to
  `.github/workflows/ci.yml` and a core test gate to
  `.github/workflows/release.yml`; updated `sdk/java` to
  `com.mysql:mysql-connector-j:8.4.0` with `sslMode=PREFERRED` / `REQUIRED`.

### Fixed

- Result metadata names character_set_results' collation as it was
  set, as MySQL's does: 255 (utf8mb4_0900_ai_ci) after a client's
  utf8mb4_0900_ai_ci handshake or SET NAMES utf8mb4, 46 after SET NAMES
  utf8mb4 COLLATE utf8mb4_bin, 63 with binary results. Text columns were
  always sent as utf8mb4_general_ci (45), or the results set's default
  collation.
- Out-of-range errors (1690) write TRUE and FALSE as MySQL does
  (`conv(true,10,2)`, it was the value 1), and a BIGINT UNSIGNED
  overflow of + - * names the expression as written
  (`cast(18446744073709551615 as unsigned) + true`), not its values.
- DELETE ... ORDER BY ... LIMIT deletes the rows MySQL 8.4 does when
  ORDER BY values tie: the rows of its WHERE's index range (BETWEEN, IN,
  ORs of one column) reach the sort in the index's order, even when
  another index gives the ORDER BY's order, and the sort takes no
  bounded queue (MySQL's DELETE filesort gets no limit). It deleted them
  in primary key order.
- A string function's result past VARCHAR's keeps its length: UPPER of
  a TEXT column is sent as MySQL's MEDIUM_BLOB of 262,140 bytes (it was
  a LONG_BLOB), and beside a CHAR in a set operation its CREATE TABLE
  ... AS SELECT column is mediumtext, not longtext. Text BLOB result
  lengths are their byte limits times the result character set's
  longest character, as MySQL sends them (a TEXT column in utf8mb4
  results is 262,140, a TINYTEXT 1,020). IF/CASE/ELT over a TEXT
  column, CAST(text_col AS CHAR) and `text_col COLLATE c` are sent with
  the column's length too; CREATE TABLE ... AS SELECT makes CAST(text_col
  AS CHAR) a text column and `text_col COLLATE c` a longtext one, as
  MySQL does. A binary string function past 65,535 bytes is sent with
  its length too (CONCAT(blob_col, 'x') is a MEDIUM_BLOB of 65,539
  bytes; it was a LONG_BLOB of 4 GiB).
- CAST AS CHAR and string functions of a DECIMAL value past 45 integer digits keep MySQL's nine words of digits too (a product with 70 integer digits has 9 decimals), as the protocol's results already did.
- max_sp_recursion_depth is honored: a procedure may call itself that many times (up to 255), and 1456 names the session's limit; every recursive CALL was refused.
- show_create_table_verbosity = 1 makes SHOW CREATE TABLE show ROW_FORMAT=DYNAMIC for a table created without a row format, as MySQL does.
- sql_auto_is_null = 1 makes a WHERE that is exactly `auto_col IS NULL` find the row of LAST_INSERT_ID(), in SELECTs, joins, UPDATEs and DELETEs, as MySQL does for ODBC clients; it found nothing.
- auto_increment_increment and auto_increment_offset are honored: generated AUTO_INCREMENT values follow the series offset, offset + increment, ... (multiples of the increment when the offset is larger), and the counter keeps InnoDB's next value (a generated value plus the increment, the series value after an explicit one), so SHOW CREATE TABLE's AUTO_INCREMENT, INSERT IGNORE, ON DUPLICATE KEY UPDATE, REPLACE and INSERT ... SELECT reservations match MySQL; values were always consecutive.
- sql_mode ALLOW_INVALID_DATES lets DATE and DATETIME columns store any day 1-31 of any month ('2024-02-31'; TIMESTAMP still refuses it), HIGH_NOT_PRECEDENCE binds NOT as tightly as ! (NOT 1 BETWEEN -5 AND 5 is 1), and REAL_AS_FLOAT reads REAL as FLOAT; all three were ignored.
- sql_notes = 0 keeps notes (DROP TABLE IF EXISTS's 1051 and others) out of SHOW WARNINGS and warning_count, and max_error_count caps the conditions SHOW WARNINGS lists while warning_count still counts them all, as in MySQL.
- div_precision_increment is honored: a division's and AVG's scale add the session's value, not always 4, and their quotient is computed with it as MySQL's do_div_mod does (at 0, 7/2 is 3), in results, column types and CREATE TABLE ... AS SELECT.
- SET checks a system variable's scope before its value, as MySQL does: a GLOBAL-only variable set without GLOBAL is 1229, a session-only one set GLOBAL 1228 and a read-only one 1238 (they were accepted or refused for their value); character_set_server/_database/_filesystem and the collation variables take only MySQL's character sets and collations (1115, 1273; NULL 1231), default_collation_for_utf8mb4 only its two collations (3721), DOUBLE variables no text (1232) and lc_messages only a locale (1649). Reading @@SESSION.x of a global variable or @@GLOBAL.x of a session-only one is 1238.
- SET of MySQL's ENUM variables (completion_type, explain_format, binlog_format, session_track_gtids, ...) takes their names in any case or an index and stores the name as MySQL writes it (1231 otherwise, 1232 for a fraction); default_storage_engine takes an engine's name (1286); optimizer_switch and optimizer_trace merge `flag=on|off|default` items into the current value as MySQL does; block_encryption_mode takes only MySQL's modes. SET session_track_gtids and other names starting with a scope word were an unknown variable. EXPLAIN without FORMAT follows explain_format (TREE, JSON).
- AES_ENCRYPT/AES_DECRYPT follow the session's block_encryption_mode (128/192/256-bit keys; ECB, CBC, CFB1, CFB8, CFB128, OFB), with MySQL's IV errors 1582 and 1882 and warning 1618, and take MySQL 8.0.30's key derivation arguments (hkdf, pbkdf2_hmac; errors 3235, 3236, 3238). Every mode encrypted as aes-128-ecb and a fourth argument was 1582.
- A DECIMAL result with more than 45 integer digits shows the fractional digits MySQL's nine-word decimals keep (27 for 46 to 54 integer digits) instead of padding to a scale of 30.
- SET of a boolean system variable (autocommit, foreign_key_checks, sql_safe_updates, ...) takes 0, 1, ON and OFF only, as in MySQL: another value, the strings '1' and 'true' and NULL are 1231 and a fraction 1232 (any value was accepted, 'maybe' as ON).
- A binary literal that is no UTF-8 compared with text of an 8-bit character set (CONVERT(x USING latin1) >= X'E282') compares as in MySQL instead of failing with 3854; only multi-byte character sets refuse it.
- COLLATION() of a derived table's or view's column is the column's collation (it was 'binary'), and COERCIBILITY() of a numeric or temporal column is 5, as in MySQL (it was 2).
- Day and time-unit interval arithmetic near year 0 follows MySQL's day numbers, whose year 0 has 365 days: '0000-01-01' + INTERVAL 365 DAY is '0001-01-01' (it was '0000-00-00'), and a result on day 0 keeps its time ('0000-01-01' - INTERVAL 1 SECOND is '0000-00-00 23:59:59'; it was NULL); TIMESTAMPDIFF counts the same days (TIMESTAMPDIFF(DAY, '0000-01-01', '0001-01-01') is 365, not 366).
- GREATEST/LEAST of an IF/CASE of integers and DECIMALs has the widest branch's scale (GREATEST(IF(c, 100, 1.0000), -1) is 100.0000), and a GREATEST/LEAST of a TIME and other values makes COALESCE/IFNULL/IF a string, so a DECIMAL branch keeps its scale there (COALESCE(1.50, LEAST(0.1, t)) is '1.50').
- CONVERT(X'..' USING cs) of a hex constant keeps cs's default collation, as MySQL's: COLLATION() reports it (latin1_swedish_ci, utf8mb4_0900_ai_ci under any connection collation), it wins a comparison with a literal, and a regular expression function's 3995 names it.
- A recursive CTE member that names the CTE twice, in a derived table or in another subquery is 3577, as in MySQL; it ran (a self-join of the CTE failed with 1052 instead).
- INSERT IGNORE ... SELECT and REPLACE ... SELECT reserve InnoDB's AUTO_INCREMENT batches for the values their rows use (a skipped row's value goes to the next row), not one per row read, and a statement of duplicates only still uses one value.
- INSERT ... SELECT ... ON DUPLICATE KEY UPDATE leaves the AUTO_INCREMENT counter where InnoDB does: a duplicate row's value goes to the next row, and the counter ends past the bulk reservations of 1, 2, 4, ... values (two duplicate rows use one value, five new rows seven); duplicates used no value at all.
- DROP TABLE of several tables, more than one of them missing, is 1051 naming every missing table ('db.a,db.b') and drops none, as MySQL 8's atomic DDL does; DROP VIEW's list of missing views is qualified the same way.
- A session whose sql_mode lacks ERROR_FOR_DIVISION_BY_ZERO (SET sql_mode = '' or 'STRICT_TRANS_TABLES') gets NULL for a division by zero with no 1365 warning, and a strict INSERT/UPDATE stores the NULL instead of failing, as in MySQL.

## [0.20.0] - 2026-12-28

### Security & Hardening

- **`pkg/storage`:** Made `PauseBackgroundFlusher` wait for any in-flight
  `flushDirtyPages` pass (`flushPassMu` + per-page suspend check); serialized
  `WAL.CheckpointBefore` file reopen against unlocked `flushPendingLocked`
  `file.Sync()` via `WAL.fileMu` (eliminating `fs.ErrClosed` WAL poisoning);
  hardened `RotateEncryptedDatabase` to check `WALHasUncheckpointedRecords`
  and persist the new salt before `os.Rename` with rollback on rename failure.
- **`pkg/btree` & `pkg/binlog`:** Guarded overflow page chains (`readOverflow`,
  `freeOverflow`, `pageIDs`) against cycles and zero-length corruption; replaced
  O(GNO) per-GNO loop in `decodeSIDBlock` with O(1) interval insertion (closing
  `COM_BINLOG_DUMP_GTID` CPU DoS); rejected path-traversal entries in
  `StreamIndex.ListSegments`.
- **`pkg/protocol`, `pkg/auth` & `pkg/audit`:** Enforced database-level
  privileges on `USE` / `COM_INIT_DB` before lookup (MySQL `1044`, preventing
  `1049` database enumeration); added `SetLocalInfileEnabled` (error `3948`)
  and `SetMaxLocalInfileBytes` stream cap on `MySQLServer`; verified current
  password on `SET PASSWORD ... REPLACE 'current'`; wired `Config.LogQueries`,
  `LogDDL`, `LogConnections`, and `LogFailedLogins` in audit logger and fixed
  escaped-quote (`\'`, `''`) and `SET PASSWORD FOR ... REPLACE` password
  masking.
- **`pkg/metrics`, `pkg/txn` & `cmd/cobaltdb-server`:** Cached
  `runtime.ReadMemStats` (1s TTL) in Prometheus handler to avoid STW scrape
  DoS; fixed `BeginWithContext` missing `RecordTxnStart()`, skipped unnecessary
  WAL fsync on 0-write commits, and updated `versionShard.peak` on single-write
  fast paths; omitted empty wire listen log when disabled, cleaned up auto-TLS
  temp directory on stop, and checked live MySQL listener in
  `MySQLServerComponent.Health()`.

### Fixed

- CAST/CONVERT of a DATE value (column, DATE literal, CURDATE(), LAST_DAY(), ...) AS TIME is 00:00:00, as in MySQL; the date was read as its number (2024-01-31 gave 00:20:24).
- RANGE INTERVAL window frames take compound units (INTERVAL '1 1' DAY_HOUR, '0-1' YEAR_MONTH, '1:30' MINUTE_SECOND), fractional amounts (rounded half away from zero; a SECOND keeps its fraction) and string amounts (their leading integer), as MySQL does; they were syntax errors. A negative amount is 3586.
- A DECIMAL user variable keeps the whole decimal value MySQL stores (SET @q = 1/7 reads back 0.142857142, an AVG of an INT 2.333333333, not the shown scale's 0.1429), and as an operand it has 30 decimals, as MySQL types it (@p + 1 of 1.50 is 2.500000000000000000000000000000), also as an EXECUTE ... USING argument (a bare ? keeps the value's digits).
- IFNULL/COALESCE of a predicate and a DECIMAL (IFNULL(a > 0, 2.5)) are a DECIMAL column whose truth values are written with its scale (1.0, 0.0), as in MySQL; the column was typed BIGINT and sent 1/0.
- A DATE/DATETIME expression compared with a string literal of no date is 1525 also as an operand of another comparison or IS NULL (1 < (DATE(x) > '12x')), as MySQL resolves it.
- JSON_VALID of a JSON-typed value is 1, as in MySQL: an extracted number (JSON_EXTRACT('[1,2]', '$[0]'), j->'$' of a number) and CAST(1 AS JSON) were 0.
- A multi-table UPDATE's SET value naming a column two joined tables have is 1052 ("in field list is ambiguous"), and a SET target qualified by a table that lacks it is 1054 naming 'tbl.col', as in MySQL; the update used to take one of the tables' columns. A join's unknown bare column in ON, WHERE or the select list is 1054 naming its clause (it was 'field list'), also under a multi-table UPDATE/DELETE, whose 1054s were sent as 1105.
- A VARCHAR or VARBINARY column copied into a shorter column of its kind and character set (UPDATE t SET short = long_col, a multi-table SET, INSERT ... SELECT long_col) fails with 1265 "Data truncated", as MySQL's field-to-field copy does, instead of 1406.
- GREATEST/LEAST of a TIME and other values are a VARCHAR of the chosen argument's text, as in MySQL: LEAST(TIME'00:00:00.0000', 0) is '0' (it was the DECIMAL 0.0000), and CREATE TABLE ... AS SELECT makes a varchar column, where a TIME value failed the DECIMAL column with 1366.
- A top-level set operation's ORDER BY leaves tied rows as MySQL's filesort of its temporary table does (std::sort past 16 rows, the bounded queue with a LIMIT) in MySQL sessions; ties used to keep the branches' row order.
- JSON functions return NULL at a NULL document or path without evaluating the arguments after it, as MySQL does (JSON_SET('[1]', NULL, x), JSON_EXTRACT(NULL, p), JSON_MERGE_PRESERVE, JSON_CONTAINS, JSON_SEARCH, JSON_OVERLAPS, MEMBER OF): an error in a later argument used to fail the statement. JSON_VALUE's path must be a string literal (1064), as in MySQL's grammar.
- SELECT DISTINCT of columns leading a covering index returns its rows in that index's order, as MySQL reads the index giving the grouping's order rather than the shortest covering key (SELECT DISTINCT c0 with KEY (c1, c0) and KEY (c0, c2)); with a LIMIT the shortest key is still read.
- A DECIMAL division or product whose scale passes 30 is written with 30 decimals in string contexts (CONCAT(d / 1.5) of a DECIMAL(40,30) d, CAST AS CHAR, LENGTH), rounded as MySQL caps it, not with the quotient's internal digits.
- A regular expression call of a binary and a character string in a SELECT without FROM is 3995 also where it never runs (a MAKE_SET bit not set, a CASE branch not taken, a WHERE 0 AND ...), as MySQL refuses it when it resolves the statement.
- Comparisons of strings whose collations MySQL cannot aggregate fail with MySQL's errors in MySQL sessions: 1267 for two operands (`a = b` of a utf8mb4_unicode_ci and a utf8mb4_general_ci column, LIKE, `<=>`, STRCMP, joins, subqueries, UPDATE and DELETE conditions, an aggregate of one), 1270 for three (IN lists, BETWEEN), and a string converted to latin1, ascii or greek compared with characters that set lacks is 1267 too (`'💡' >= CONVERT('_' USING latin1)`); such statements used to return rows. Columns declared in a character set the engine stores as UTF-8 are not checked.
- NULLIF has its first argument's collation (COLLATION(NULLIF('a', 0x61)) is the connection's, not binary), and a BINARY/VARBINARY/BLOB column compared with a case-insensitive column, in an IN list with one, or under a string function, compares bytes as in MySQL: `s = b` with s 'ABC' and b 'abc' was true.
- ELT choosing a hex literal reads it as a number where MySQL does (arithmetic, IN lists, BETWEEN, the lengths of LEFT/REPEAT/SPACE), and so do IF/CASE/NULLIF choices of one in IN lists and BETWEEN: ELT(2, 0x41, 0x42) + 0 was 0 and SPACE(ELT(1, 0x05)) empty.
- A sort or a sort-based GROUP BY over a primary key range (`WHERE id >= 1 ... ORDER BY s`) leaves tied rows, and a case-insensitive group's spelling, as MySQL's filesort of the range does, rather than as an index on the sort key would give them; a WHERE naming the table (`qa.id`) no longer made a grouping read that index.
- An ORDER BY over rows read through a secondary index's range leaves tied rows as MySQL's filesort does over the index's order (with LIMIT, its bounded queue), so SELECT pages and the rows UPDATE/DELETE ... ORDER BY ... LIMIT change match MySQL's
- Rows read through a secondary index's range (IN lists, ranges, LIKE prefixes, ORs over one column, one value of a composite index) come in the index's order, as MySQL's range read gives them: unordered results, LIMIT without ORDER BY, GROUP_CONCAT and DOUBLE sums' last digits follow it; USE/FORCE/IGNORE INDEX hints decide whether the read follows the index, and a primary key range that reads no more rows keeps key order
- A string function of NULL arguments is a binary string, as in MySQL: CHARSET(LEFT(NULL, 2)), CHARSET(REPEAT(NULL, 2)) and the like are binary (they read utf8mb4), and REGEXP_LIKE/REGEXP_SUBSTR/REGEXP of LOWER(NULL), TRIM(NULL) and the like fail with 3995 (they returned NULL); a NULL call next to a string gives way, as CONCAT(LOWER(NULL), 'a') is utf8mb4
- TRIM(... FROM str) keeps str's collation (TRIM(BOTH 'x' FROM ci_column) = 'YZ' compared byte-wise, and CHARSET(TRIM(BOTH NULL FROM 'a')) read binary)
- GREATEST/LEAST of numbers and strings compare every argument as text under the strings' collation, as MySQL does: LEAST('€', 0) and LEAST('💡', 0.5) are the string under utf8mb4_0900_ai_ci, where symbols sort before digits (they compared bytes)
- A hex or _binary literal that is no UTF-8 compared through IN, LIKE or BETWEEN with a character column or CAST AS CHAR, or with a string function of one (CONCAT(CAST('a' AS CHAR), 'b')), fails with 3854 as MySQL's comparison does (it returned 0)
- Regular expression functions follow MySQL's character set rules in two more places: a FIELD/LOCATE/INSTR number inside a string function is binary when the searched string is (REGEXP_INSTR(CONCAT(FIELD(0x61, 'a')), 'a') is 3995), and a REGEXP_REPLACE result matches binary and character strings alike (REGEXP_LIKE(REGEXP_REPLACE('a', 'a', 'b'), 0x62) failed with 3995)
- 3854 messages show six bytes of the value followed by "..." and write 0x7F as it is, as MySQL's do
- An index range read of a key with DESC parts gives rows in the key's own order (descending parts descending)
- EXPLAIN shows keys by their in-table names (a key named like another table's showed the catalog's prefixed name), "Using index condition" for conditions an index read pushes down, and MySQL's filtered estimate for the conditions left over; a LIKE prefix's range names its index
- An ALTER TABLE adding a key named like one whose columns it drops (ADD UNIQUE a (c), DROP COLUMN a) is accepted, as MySQL drops that key with its columns; it failed with 1061
- A multi-action ALTER TABLE reports generated column errors where MySQL does: 1221 first, then 3821, then 3108 for a dropped or renamed column a kept generated column reads and 3106 for a changed STORED status, in column order and before the other name checks; dropping a column together with the generated columns that read it succeeds

## [0.19.0] - 2026-12-28

### Added

- **CI/Release:** Added `.github/workflows/release.yml` to build cross-compiled
  binaries (`make release`), verify `checksums.txt`, and publish GitHub
  Releases automatically on `v*` tag pushes.

### Security & Hardening

- **`pkg/security` (RLS):** Fixed inverted `AND`/`OR` and `NOT` operator
  precedence to match SQL (`OR < AND < NOT`, preserving `BETWEEN ... AND ...`),
  enforced fail-closed SQL `NULL` semantics across comparisons, `IN`/`NOT IN`,
  and `LIKE`/`NOT LIKE`, fixed `parseValueList` panic on lone quotes and
  quoted commas, and bounded expression nesting depth (`maxRLSExprDepth = 64`).
- **`pkg/protocol`:** Enforced admin privilege (`1227`) and audit logging with
  `SOURCE_PASSWORD`/`MASTER_PASSWORD` redaction on all replication and binlog
  commands (`COM_REGISTER_REPLICA`, `COM_BINLOG_DUMP_GTID`, `CHANGE REPLICATION
  SOURCE TO`, `START`/`STOP`/`RESET REPLICA`, `SHOW REPLICA STATUS`, `FLUSH
  BINARY LOGS`, `SHOW BINARY LOG STATUS`/`LOGS`); moved `authorizeStatement`
  ahead of `ValidateSQLForSession` in `COM_STMT_PREPARE`; recorded prepared
  statement writes in binlog; unescaped SQL doubled quotes in replication
  options.
- **`pkg/auth` & `pkg/server`:** Revoked native wire auth sessions on
  disconnect and re-authentication (preventing session-table exhaustion DoS);
  keyed HTTP per-client rate limiting strictly on peer IP instead of spoofable
  `X-Client-ID`; fixed case-sensitivity bypass in `BindCurrentUser` and
  database-case consistency in `GrantPermission`/`RevokePermission`.
- **`pkg/logger` & `pkg/replication`:** Escaped CR/LF in text log output and
  sorted fields deterministically; made `ParseLevel` case-insensitive; switched
  replication CRC32 to hardware-accelerated `hash/crc32.ChecksumIEEE`; added
  `maxReplicationSlaves = 256` cap and bounded `DecodeRowsPayload` initial
  allocation.
- **`pkg/engine`, `pkg/scheduler`, `cmd/cobaltdb-cli`, `cmd/cobaltdb-migrate`:**
  Masked binlog `TableID` to 48 bits; fixed scheduler worker disable/re-enable
  `JobStatusRunning` race and retry timer leak; fixed `.quit`/`.exit` in
  `cobaltdb-cli` to run `defer db.Close()`; added `version` variable and path
  traversal validation to `cobaltdb-migrate`.

### Fixed

- A multi-action ALTER TABLE reports the error MySQL 8.4 reports when several actions fail, in MySQL's phase order: a dropped column a foreign key of the table needs (1828, also next to a DROP FOREIGN KEY of another or a missing key), missing drop targets (1091), the new keys in statement order (a second primary key 1068, also before an added column's 1171; a missing key column 1072; a whole TEXT/BLOB column 1170), a dropped index a foreign key needs that no other action replaces (1553), the column types of the table's foreign keys, existing and added, over every MODIFY/CHANGE (3780), a copy renaming a foreign key's column (1846), the types of foreign keys referencing the table (3780), defaults (1067), row conversions (1366) and CHECK expressions (1054). Each used to come out in action order, so a later DEFAULT, CHECK or row error hid the one MySQL gives
- An ALTER TABLE that drops a column and adds one of the same name keeps the indexes over it whole, over the new column, as MySQL does; they lost the column (a multi-column index) or were dropped
- 1828, 1829, 3730 and 3780 name the foreign key MySQL names: a table's keys in name order, keys referencing a table child table by child table in creation order (they came in map order, so the named key changed between runs)

## [0.18.0] - 2026-12-28

### Added

- **Inbound replica reconnect resilience (`pkg/protocol`):**
  - Background GTID sync loop now applies exponential backoff (`250ms` up to
    `5s` default or `SOURCE_CONNECT_RETRY` seconds) on consecutive primary
    outages and resets immediately on recovery.
  - `SHOW REPLICA STATUS` reports `Replica_IO_Running = 'Connecting'` and
    `Last_Error` during primary outages, returning to `'Yes'` with cleared
    error once reconnected.
  - Persisted `connect_retry_sec` in `replica.json` and added
    `TestMySQLReplicaSQLReconnectsAfterPrimaryOutage`.

## [0.17.0] - 2026-12-28

### Added

- **Persistent replica state (`replica.json`) & auto-resume:**
  `MySQLServer.SetReplicaStatePath` (automatically wired to
  `<data>/replica.json` in `cobaltdb-server` disk mode) atomically persists
  `CHANGE REPLICATION SOURCE TO` configuration, running state, and
  `executed_gtid_set` (`0600` permissions) and automatically resumes
  background GTID replication after server restarts.
- **Production soak & crash-recovery integration test:** Added
  `TestProductionSoakConcurrentTransfersCheckpointAndCrashRecovery` exercising
  concurrent transactional writers, concurrent `REPEATABLE-READ` invariant
  readers, live checkpoints, abrupt crash + WAL recovery, and secondary index
  verification.

### Fixed

- Column DDL on a partitioned table rewrote no rows: its rows are in the partition trees and ADD/DROP/MODIFY/CHANGE COLUMN and FIRST/AFTER read the table's own tree, so ADD COLUMN ... DEFAULT left existing rows NULL and DROP/MODIFY/moves read them back shifted into the wrong columns (data corruption); CREATE INDEX and the index rebuild on open left the index empty (lookups missed every existing row, CHECK TABLE reported Corrupt), and ADD CHECK accepted rows violating it
- Partitioning as MySQL refuses it: DROP or rename of a column the partitioning reads (3855; a rename left the partitioning naming a missing column), foreign keys on or to partitioned tables in MySQL sessions (1506), BLOB/TEXT/JSON/spatial columns (1502), partition expressions with other functions or operators (1564), constant or timezone-dependent values (1486), random and time functions (MySQL's 1064 wording) and fractional results (1491), and temporary partitioned tables (1562)
- RANGE/LIST COLUMNS partitioning compares text under the columns' collations ('M' went below 'm' under a case-insensitive collation, LIST COLUMNS refused 'A' for 'a')
- CREATE TABLE ... LIKE copies the partitioning, and a table whose AUTO_INCREMENT column a secondary key leads failed with 1075; partition COMMENT, MAX_ROWS and MIN_ROWS are kept for SHOW CREATE TABLE and PARTITIONS.PARTITION_COMMENT
- UPDATE ... PARTITION (...) moved a row out of the named partitions; it is 1748 (a warning under IGNORE) as in MySQL, and UPDATE IGNORE of a keyless partitioned table failed with 1526 instead of skipping the rows no partition takes
- A row of a keyless partitioned table that an UPDATE moved to another partition takes a new row id, as InnoDB inserts it there: the tombstone its old key left in the first partition hid it from index lookups (wrong results), a transaction moving a row and back lost it from COUNT(*), and a scan returned it at its old place
- Partitioned tables read only the rows a statement needs: a scan stops at its LIMIT (LIMIT 5 of 200,000 rows read every row: 45 ms), ORDER BY <key or index> LIMIT walks the keys of every partition merged (96 ms to 0.1 ms), primary key ranges read their keys (id > 199000: 170 ms to 3 ms), joins look partitioned tables up by key or index (400 ms to 0.04 ms), and a WHERE on an indexed column serves grouped and aggregate queries (COUNT(*) WHERE a = 77: 208 ms to 0.6 ms), COUNT(*) of a whole one counts its partitions in place (180 ms to 22 ms), its SUM/AVG/MIN/MAX read the partitions as an unpartitioned table is read (166 ms to 81 ms), and MIN/MAX of its primary key read each partition's first or last key. Rows a lookup finds come in MySQL's order: range by range (an IN list's values each a range), within a range partition by partition (they came in key order across the partitions)
- EXPLAIN reports a primary key range or IN list, and an IN list on an index, as a range read of that key (it said index_merge without a key), and lookups on partitioned tables as such, with their partitions (they read as ALL)
- KEY partitioning places rows where MySQL does: MySQL's key hash over the stored bytes of integer, DATE, DATETIME, YEAR and binary string columns (rows went to other partitions than in MySQL, so PARTITION (p) selections, EXCHANGE PARTITION and dumps disagreed), KEY () hashes every primary key column, and IS NULL on a HASH or KEY table reads the partition NULL goes to (it read p0 and missed the rows). Tables partitioned before keep their placement until repartitioned; other column types keep the previous hash
- EXCHANGE PARTITION of a table without a primary key hid an incoming row behind the row of another partition that had the same row id: COUNT(*), grouped queries, PARTITION (p) and index lookups missed it (the rows now take new row ids where they collide)
- REPLACE of an existing row of a partitioned table failed with 1062 inside a transaction and in every autocommit statement on a disk database: the INSERT did not see the DELETE of the holder buffered under its partition
- A set operation's column is typed once over all its branches, as MySQL types it: TEXT UNION CHAR UNION NULL is mediumtext (it was longtext, the third branch widening the second's type again), a binary branch makes the column BINARY/VARBINARY of the longest side in bytes or a BLOB beside a BLOB or TEXT type (it was text), and CREATE TABLE ... AS of a set operation makes a VARCHAR/VARBINARY over 512 TEXT/BLOB, while a derived table's column reading a column keeps its VARCHAR (it was text)
- A derived table's, view's or CTE's ORDER BY without LIMIT is ignored where MySQL ignores it: under an outer query that groups, aggregates, uses DISTINCT, HAVING or ORDER BY, or joins it (SELECT GROUP_CONCAT(c) FROM (SELECT c FROM t ORDER BY c DESC) d lists c in table order, as MySQL does); a view whose only ORDER BY is so ignored is merged into the outer query
- An UPDATE's warnings and strict errors name the row by the rows MySQL read to reach it, matched or not (UPDATE t SET a = 'x' WHERE a > 1 failing on the table's sixth row says 'at row 6'), with a primary key range counting only the rows in its range
- A multi-row INSERT through a view WITH CHECK OPTION whose earlier row is a duplicate key or a value its column refuses reports that error (1062, 1406, 1264), as MySQL, which checks each row's option just before writing it, does, instead of the later row's 1369
- Window functions over more than 100 rows tie as MySQL's filesort does when a sort key is an expression: a variable-length key (VARCHAR) decides the algorithm alone and integer arithmetic keys (g + h, x % 3) are fixed-length, so such windows, and ORDER BY of such expressions over more than 100 rows (ORDER BY CONCAT(s, c)), no longer fall back to table order for their ties
- A merged derived table reads only the columns its outer query reads, so a covering index serves it and gives its row order as in MySQL (SELECT GROUP_CONCAT(id) FROM (SELECT id, g, s FROM t) d listed ids in primary key order where MySQL reads KEY (g)), while the columns of a view's or derived table's dropped ORDER BY still count as read (a view ordered by a column outside the index was read through the index); a view read by a derived table ignores its ORDER BY when the outermost query does; a SELECT item aliased like an indexed column (SELECT id, NULL AS g) no longer cancels the covering index order; and a materialized derived result (DISTINCT, LIMIT) grouped with GROUP_CONCAT or DISTINCT aggregates meets each group's rows in MySQL's filesort order
- INSERT ... SELECT and CREATE TABLE ... SELECT read a range of a partitioned table in index order, as MySQL's ordered index scan does (rows were inserted partition by partition, so AUTO_INCREMENT values and the row a failing insert names differed), and read it so even over most of a small table, scanning the partitions only when the range takes every row
- Window functions of a single-table statement in a MySQL session number and order tied rows as MySQL's filesort sorts them (ROW_NUMBER() OVER (ORDER BY g) over a table of more than 16 rows numbered each g's rows in table order), windows sorting alike (PARTITION BY g ORDER BY x and ORDER BY g, x too) are evaluated one after the other as MySQL reorders them, the later ones not sorted again, so a query without ORDER BY returns its rows in MySQL's last window's order, and the statement's ORDER BY sorts the windowed rows whole afterwards, LIMIT included, as MySQL does (ties kept the window's order)
- ORDER BY of a partitioned table read by a scan leaves tied rows in MySQL's order (its filesort over the partitions read one after the other)
- `cobaltdb-migrate -cmd version` prints the version the binary was built with
- ALTER TABLE ... ADD/DROP PRIMARY KEY of a partitioned table rekeys the rows in their partitions (it failed with 1105); a key leaving out a partitioning column is 1503 and dropping the key KEY () partitions by is 1488
- LOAD DATA LOCAL into a PARTITION (...) set skips a row routed elsewhere with warning 1748, as MySQL 8.4 does
- A hex or `_binary` literal next to a text column or CAST(x AS CHAR) takes the other operand's collation, as MySQL's coercibility rules give it: `CAST('St' AS CHAR) = 0x7374` and LIKE/IN/LEAST compared bytes, and CONCAT(c, 0x41) was a binary string (LEFT and CHAR_LENGTH counted bytes, UPPER changed nothing, COLLATION() said binary)
- "out of range" (1690) messages name the expression as MySQL prints it: synonyms by their canonical names (`pow`, `lower`, `substr`, `std`, `ceiling`, `dayofmonth`, `now`, BIN and OCT as `conv(x,10,2)`, INSTR as `locate` with its arguments swapped), MOD and DIV as operators, predicates (IS NULL, IN, BETWEEN, LIKE), AND/OR/XOR with `(0 <> x)` operands, NOT as `(0 = x)`, date arithmetic with `interval`, and session functions by name instead of their values; such expressions fell back to a shorter text
- CREATE TABLE ... AS SELECT typed ABS, ROUND, TRUNCATE, CEIL and FLOOR of an UNSIGNED column as text; they are int/bigint unsigned as in MySQL, MOD, % and DIV of INT-sized unsigned operands are int unsigned, and a set operation of a BIGINT UNSIGNED column with a signed integer literal is DECIMAL(20,0) (it was BIGINT, which cannot hold values past 2^63)
- A row of a table without a primary key that an UPDATE had moved to another partition was lost by a later REMOVE PARTITIONING, PARTITION BY or REORGANIZE PARTITION: the tombstone the move left under its key in the old partition was written over the live row. The live row now wins. REORGANIZE PARTITION of a RANGE COLUMNS table over several columns checks its tuple bounds (1493) and routes by every column
- INSERT IGNORE failed as a whole on a row no partition takes (1526) or one outside its PARTITION (...) list (1748); it now skips the row with the error as a warning, as MySQL does, UPDATE IGNORE of a table with a primary key skips such rows too, and a partitioned table gives the AUTO_INCREMENT values a statement did not use back at its end, as MySQL's partition handler does. A NULL HASH partitioning value went to the first partition; it is LLONG_MIN, as in MySQL, so it goes to partition |LLONG_MIN % n| (p2 of three)
- RANGE COLUMNS and LIST COLUMNS over several columns kept only the first column and the first value of each bound or tuple, so rows went to the wrong partition (`(1, 50)` under `LESS THAN (1, MAXVALUE)` landed in the MAXVALUE partition, `(1, 'c')` was accepted by a LIST of `(1, 'a')`); rows are now routed by the tuple of their values, as MySQL does, with its checks (1493 for bounds that do not increase, 1495, 1657, 1064 for column lists of the wrong length). LINEAR HASH places rows by MySQL's powers-of-two rule, KEY keeps every column and ALGORITHM = 1, `PARTITIONS n` with named partitions keeps the names (1064 when the counts differ), and SHOW CREATE TABLE and information_schema.PARTITIONS show the method (LINEAR, COLUMNS), the column list and LIST descriptions as MySQL does
- A table value constructor taking a bare `(...)` row next to `ROW(...)` rows (`INSERT INTO t VALUES ROW(1), (2)`, `(VALUES (1)) AS d`) is a syntax error, as in MySQL; the bare row was accepted
- ALTER TABLE ... ADD PARTITION of a HASH or KEY table left every row where it was, so a lookup routed to its new partition missed it; such additions now move the rows, as do the new COALESCE PARTITION n and ADD PARTITION PARTITIONS n. ALTER TABLE ... EXCHANGE PARTITION p WITH TABLE t [WITH | WITHOUT VALIDATION] swaps a partition's rows with a table's, with MySQL's checks (1177, 1732, 1733, 1735, 1736, 1737, 1740). ALTER TABLE ... ANALYZE/CHECK/OPTIMIZE/REPAIR/REBUILD PARTITION are accepted with MySQL's result sets, DROP PARTITION counts the names before looking them up (1508), TRUNCATE PARTITION names the unknown partition (1735), partition names are checked (1567, 1059), and the partition errors 1492, 1509, 1514 and 1515 are MySQL's
- Column types MySQL refuses are refused: ENUM/SET members past 255 characters (3505), a SET of more than 64 members (1097) or with a comma in a member (1367), YEAR(2) (1818), TEXT(n) past 4294967295 (1439), and ENUM/SET members repeated with ASCII case folded under the default collation too (1291, naming the first spelling); without strict mode CREATE TABLE turns a VARCHAR or VARBINARY too long for its character set into MEDIUMTEXT/LONGTEXT or MEDIUMBLOB/LONGBLOB with note 1246, as MySQL does
- Column, CHECK, foreign key, view, database, procedure, function, trigger and CTE names past 64 characters are 1059 when parsed, a SET user variable name past 64 characters is 3061, an index name ending with a space 1280 and DROP TABLE of a name ending with one 1103, as MySQL's parser refuses them; they were accepted (a long column name was refused only after the table's existence was checked)
- Tables are held to MySQL's definition limits: 1017 columns (generated and functional key part columns included, 1117), 64 keys (PRIMARY and FULLTEXT included, 1069), 16 key parts (1070), and comments of 2048 characters for tables (1628) and 1024 for columns (1629) and indexes (1688), cut with a warning without strict mode; they were accepted
- A query block, multi-table UPDATE or multi-table DELETE joining more than 61 tables is MySQL's 1116 "Too many tables; MySQL can only use 61 tables in a join"; it ran, and query blocks nested more than 64 deep are 1473 "Too high level of nesting for select"
- JSON text nested deeper than 100 arrays or objects is MySQL's 3157 "The JSON document exceeds the maximum depth." in JSON functions (JSON_VALID included), CAST AS JSON and JSON column writes; it was accepted
- Nested IN/EXISTS subqueries, chains of CTEs each joining the one before, and chains of views each joining the one before no longer take time exponential in their depth (uncorrelated subqueries were copied per row and missed the subquery caches, a CTE's collations and a view's result column metadata were worked out again per reference), and a JSON_TABLE document may read an outer query's column, qualified or by its bare name, as MySQL's outer references allow
- A CTE naming itself without a UNION no longer overflows the stack and kills the server: under RECURSIVE it is 3573, otherwise its name in its body reads the table of that name; long and nested expressions no longer take cubic or exponential time (a 2,000-term integer sum took 30 s, 20 nested derived tables 6 s, nested COALESCE and SUBSTRING doubled per level); a BEFORE INSERT trigger reads an AUTO_INCREMENT key left to the counter as 0 and a key it sets is the row's key (rows were stored under the key generated before the trigger, where lookups and CHECK TABLE found them misplaced) and raises the counter, JSON_TABLE's ON ERROR/ON EMPTY errors are 3156/3665/3666/3669 and document errors 3141 with MySQL's reason, a JSON_TABLE repeating a column name is 1060, 1093 names the changed table's alias, information_schema's ENUM columns sort by member position, and 1193 writes a qualified SET target as NEW.note, as in MySQL
- A CHECK constraint reading an AUTO_INCREMENT column is 3818, in MySQL sessions COLLATE of an unknown collation is 1273 and of a string literal of another character set 1253, `@x := e` has e's type and nullability, EXECUTE of LIMIT ? with 18446744073709551615 returns every row, DROP VIEW IF EXISTS naming a base table is note 1347 (the views named still dropped), and non-strict writes warn 1265 for '' into an ENUM without that member and for a number naming no date in a DATE/DATETIME/TIMESTAMP column, a LIMIT in an IN/ALL/ANY/SOME subquery is 1235, IN ((SELECT ...)) is an IN subquery, a multi-row INSERT ... ON DUPLICATE KEY UPDATE id = LAST_INSERT_ID(id) that inserts rows keeps the first generated id, INSERT IGNORE ... ON DUPLICATE KEY UPDATE warns 1062 for an update it skips and counts it as a duplicate, a CALL failing after a result set sends that result set before the error, a temporary table's generated CHECK names use its given name, and CREATE TABLE ... SELECT NULL makes a VARBINARY(0) column, as in MySQL

## [0.16.0] - 2026-12-28

### Added

- **Live TCP MySQL v4 binlog replication client & SQL control (`P06.2`):**
  - `pkg/binlog`: Added `EncodeRegisterReplica`, `EncodeBinlogDumpGTID`,
    `GTIDSet.Snapshot`, `PullBinlogGTID`, and `SyncFromSource` for live TCP
    replication over MySQL Classic handshake (`caching_sha2_password`,
    `mysql_native_password`, `AuthSwitchRequest`), `COM_REGISTER_REPLICA`,
    and `COM_BINLOG_DUMP_GTID` with CRC32 verification and GTID idempotency.
  - `pkg/engine`: Added `DB.SyncFromMySQLSource` to pull and apply live
    MySQL v4 GTID binlog streams directly into a CobaltDB database.
  - `cmd/cobaltdb-cli`: Added `binlog-sync` subcommand
    (`-source <host:port> [-user root] [-password pw] [-server-id 2] [-executed-gtid <set>] [-timeout 30s]`).
  - `pkg/protocol`: Wired `CHANGE REPLICATION SOURCE TO ...`,
    `START REPLICA`, `STOP REPLICA`, `RESET REPLICA [ALL]`, and
    `SHOW REPLICA STATUS` (plus legacy `CHANGE MASTER TO` / `SLAVE` aliases)
    with background GTID sync loop and clean shutdown on `MySQLServer.Close()`.

### Fixed

- RELEASE SAVEPOINT in a session with no transaction is 1305, DROP INDEX `PRIMARY` ON t drops the primary key, DROP PRIMARY KEY alone reports the table copy's records, an index declared USING HASH gets note 3502, and a non-strict INSERT warns 1048 once per NOT NULL column it writes NULLs to (UPDATE per row), a row's warnings come in the order the statement assigns its columns, and an INSERT ... SELECT ... ON DUPLICATE KEY UPDATE value naming target.col is 1052 when the SELECT reads the target unaliased, SET TRANSACTION with a repeated or malformed characteristic is 1064, a read-only session or transaction refuses CREATE/DROP TEMPORARY TABLE (1792) while its COMMIT of temporary table writes succeeds, user variable result columns are nullable, integers LONGLONG of length 21, and JSON wildcard and range paths list the JSON nulls they reach, as in MySQL
- System variable result columns carry MySQL 8.4's metadata (nullable; switches LONGLONG of length 1, integers LONGLONG of length 21 with their sign, DOUBLE(23,6), strings VAR_STRING of 21845 characters), computed strings decimals 31, truth values (a = b, IN, LIKE, NOT, IS TRUE, ...) LONGLONG of length 1 (STRCMP and INTERVAL 2; x IS TRUE NOT NULL), a BIGINT UNSIGNED value kept in a user variable reads back unsigned, PREPARE answers "Statement prepared", START TRANSACTION refuses READ ONLY with READ WRITE and a trailing comma (1064), CAST(decimal AS JSON) keeps the DECIMAL's scale, a CAST AS DECIMAL that clamps warns 1264 naming its select item (an error in strict data changes), a recursive CTE member's error carries no engine prefix, ALTER COLUMN SET DEFAULT (expr) is an expression default (a parenthesized plain literal stays a literal), and the 0b101 bit-value literal is read, as in MySQL
- Windows that all have an empty OVER () meet the rows in the statement's ORDER BY order (also a join ordered by its first table's columns), as MySQL sorts them first: SELECT id, ROW_NUMBER() OVER () FROM t ORDER BY id DESC numbers the highest id 1; window frames ending before their start are 3586, starting at UNBOUNDED FOLLOWING 3584, ending at UNBOUNDED PRECEDING 3585, and a one-bound frame starting FOLLOWING a syntax error, as in MySQL (they ran)
- A call of a function that does not exist is 1305 naming it as written (`FUNCTION db.NoSuchFn`, it was lower-cased), and MySQL's data dictionary functions (CAN_ACCESS_*, GET_DD_*, INTERNAL_*) are 3566 "Access to native function ... is rejected." as in MySQL 8.4
- Variables MySQL 8.4 removed that older drivers still read (@@query_cache_size, @@tx_isolation, @@have_ssl, ...) keep answering instead of failing with 1193
- CREATE TABLE refuses a PRIMARY KEY over a missing column (1072), and a generated column reading itself or a generated column defined after it is 3107 at CREATE TABLE, ADD COLUMN, MODIFY and column moves, as MySQL 8.4 refuses them (they were accepted)
- An unknown system variable is 1193, read (@@x) or SET (it read NULL and SET was accepted), and SET of an integer system variable refuses strings, fractions and NULL (1232) and clamps numbers to the variable's range with warning 1292, as MySQL 8.4 does
- COLLATION() and CHARSET() report the character set an expression names (CONVERT(x USING latin1), CAST AS CHAR CHARACTER SET, _latin1'a', COLLATE latin1_bin and collation-keeping functions of them) instead of utf8mb4's, and CONVERT(x USING binary) is a binary string, as MySQL 8.4 does
- YEAR(x) next to aggregates without GROUP BY is sent as a YEAR, as MySQL 8.4 sends it (it went out as BIGINT UNSIGNED)
- A view no longer exposes its table's other columns: an outer query naming a column the view leaves out is 1054 (an inlined view read the table's column), ORDER BY over a view or derived table reports an unknown name as the order clause's, and SHOW CREATE VIEW writes the column list quoted, the query's own item names and WITH CASCADED/LOCAL CHECK OPTION as MySQL does
- CAST(x AS CHAR(n)) and CAST(x AS BINARY(n)) of a longer value warn 1292 (an error in strict data changes), and the BINARY operator and BINARY as a type attribute warn 1287, as MySQL 8.4 does
- Result column metadata carries MySQL's BINARY flag: on computed numbers and on temporal values other than MIN/MAX, IFNULL and similar hybrid results, not on numbers read back from a temporary table (DISTINCT, grouping without an index, windows); MIN/MAX of a YEAR column without GROUP BY is a YEAR (no ZEROFILL; year in CTAS), and MIN/MAX of a column in arithmetic is typed over no rows
- A failing statement keeps the warnings it raised before its error in SHOW WARNINGS, as MySQL's diagnostics area does
- ALTER TABLE adding or dropping a VIRTUAL column reports copied rows as MySQL 8.4 decides the copy: non-unique indexes and CHECKs needing no validation (in place) and column defaults and visibility (instant) no longer count as a copy, while a dropped indexed column and a VIRTUAL column dropped next to only added columns do
- Deprecated type and character set syntax warns as MySQL 8.4's parser does: integer display widths, ZEROFILL, floating point digits and UNSIGNED DECIMAL/FLOAT columns (1681), YEAR(4) and utf8mb3 (1287), utf8 (3719), NATIONAL/NCHAR/NVARCHAR (3720) and utf8mb3 collations (3778), in DDL, SET NAMES, CONVERT ... USING and CAST
- A CALL reports its last body statement's row count as affected rows, SELECT ... INTO in a procedure sets ROW_COUNT() to the rows it assigned, and one finding no row without a handler warns 1329, as in MySQL
- GROUP BY an aggregate expression equal to a select item (GROUP BY SUM(v) with SUM(v) selected) is 1056 naming the item, as in MySQL (it was 1111)
- A key repeating an earlier key of the same kind over the same key parts warns 1831 ("Duplicate index ... is deprecated"), a table's first FULLTEXT key added by ALTER TABLE or CREATE INDEX warns InnoDB's 124, and ALTER TABLE ... DISABLE/ENABLE KEYS notes 1031 with a plain OK, as MySQL does
- COMMIT and ROLLBACK take MySQL's completion types: AND CHAIN begins a new transaction with the same access mode, RELEASE closes the connection after the answer (both were refused), and AND CHAIN RELEASE is a syntax error
- COMMIT, ROLLBACK and SAVEPOINT without a transaction clear the session's warnings like any other statement (SHOW WARNINGS kept the previous statement's)
- A CTE column list of the wrong length is 1353 (it was ignored), and a CTE name repeated in one WITH clause is 1066, as MySQL reports them
- JSON functions called with a wrong number of arguments (JSON_OBJECT with an odd count, JSON_SET without a value, JSON_KEYS with three, ...) are 1582 when the statement is parsed, and 1582 names the function as the statement writes it, as MySQL does
- A date-time text with more than six fractional digits rounds to microseconds in date functions, as MySQL does (DATE('2024-01-01 23:59:59.9999995') is 2024-01-02, TIME() of it 24:00:00.000000; the digits were cut)
- TIME values compared with strings follow MySQL: a TIME expression (CAST AS TIME, a TIME literal, TIME functions) or a TIME column compared with a string that is no constant compares the strings, and strings shaped like times compare as strings ('10:05:03' = '10:05:03.000' and '100:00:00' > '99:00:00' are false); only a TIME column compared with a constant converts it
- SHOW [SESSION] STATUS and SESSION_STATUS report the session's own Questions and Com_* counts (they reported the server's), and a query counts itself before it runs, so SHOW STATUS includes itself as in MySQL
- CREATE TABLE IF NOT EXISTS ... SELECT of an existing table answers a plain OK, without a Records line, as MySQL does
- A row UPDATE IGNORE skips still counts as matched, so the OK packet reads "Rows matched: 1  Changed: 0" as in MySQL
- CHECK constraint names are unique in the schema, case ignored (3822 for a CREATE TABLE repeating a name or using another table's, and for ALTER TABLE ADD CHECK naming another table's), table and column names past 64 characters are 1059, a table name ending in a space is 1103, and 6125 names an unnamed foreign key by its place among the table's unnamed keys, as MySQL does
- CHAR's codes, CONV's bases and INTERVAL amounts read from text warn 1292 as MySQL does (a SECOND amount as a DECIMAL, '1.5x' SECOND adding 1.5 seconds), and CAST of a DECIMAL past BIGINT to SIGNED/UNSIGNED warns 1292; strict data changes refuse them
- OK packets carry MySQL's "Records: n  Duplicates: d  Warnings: w" info for multi-row INSERT/REPLACE, INSERT ... SELECT (IGNORE's skipped rows and REPLACE's and ON DUPLICATE KEY UPDATE's duplicates counted as MySQL does), ALTER TABLE, CREATE/DROP INDEX and CREATE TABLE ... SELECT; an ALTER TABLE MySQL runs by copying (type changes, enforced CHECKs, STORED columns, CONVERT TO, ALGORITHM=COPY, ORDER BY) reports the rows copied, ALTER TABLE ... ORDER BY of a clustered table warns 1105, and TRUNCATE TABLE reports no affected rows
- A join's ORDER BY of an unqualified column of a joined table that the select list lacks (`SELECT a.x FROM a JOIN b ... ORDER BY y`) sorts the rows; it was skipped, returning them in join order
- A subquery in a SELECT item reads the aliases of earlier items, and one in HAVING or ORDER BY every alias, as MySQL resolves them (`SELECT x + 1 AS q, (SELECT q) ...`); an aggregate's alias read there is 1247 and a window function's alias read there or by HAVING 3594
- information_schema has MySQL 8.4's InnoDB tables: INNODB_FOREIGN/INNODB_FOREIGN_COLS list the foreign keys with InnoDB's action bits, INNODB_TABLESTATS the tables, INNODB_METRICS MySQL's 314 counters, INNODB_BUFFER_POOL_STATS, INNODB_CMP* and RESOURCE_GROUPS MySQL's rows, ST_SPATIAL_REFERENCE_SYSTEMS MySQL's 5238 systems, and the buffer page, tablespace and full-text cache tables answer with MySQL's columns instead of 1146; INNODB_TABLES.N_COLS counts InnoDB's hidden columns, information_schema.TABLES lists MySQL's 78 tables, and an unknown information_schema table is 1109; performance_schema's other 104 tables (digests, waits, stages, replication, data locks, ...) answer with MySQL's columns and no rows
- A missing table named through a database qualifier is 1049 "Unknown database 'x'" when the qualifier names no database, else 1146 naming the qualifier written ("Table 'sys.version' doesn't exist"), and a missing function or procedure called through one names it (FUNCTION nosuch.f does not exist), as in MySQL; the session's database was named instead
- FORMAT_BYTES and FORMAT_PICO_TIME write values from 100000 units up in exponent form (8.67e+11 EiB), as MySQL does
- SHOW WARNINGS, SHOW ERRORS and their COUNT(*) forms keep the conditions but count none of their own in OK/EOF packets, as MySQL's do (clients printed "1 row in set, 1 warning" for SHOW WARNINGS)
- CREATE DATABASE IF NOT EXISTS of an existing database reports one row and note 1007, DROP DATABASE IF EXISTS of a missing one notes 1008, DROP DATABASE counts the views it drops with the tables, and a dropped name other than the session's is forgotten (no longer in SHOW DATABASES, also after a restart), as MySQL 8.4 does
- RESET PERSIST, PURGE BINARY LOGS, RESET BINARY LOGS AND GTIDS, ALTER INSTANCE, INSTALL/UNINSTALL PLUGIN and COMPONENT and CLONE parse and answer as a MySQL 8.4 server without a binary log, keyring or clone plugin does (OK, or 3615, 3185, 3805, 4035, 1126, 3527-3529, 3537, 1124, 1125, 1619, 1305, 1524) instead of 1064; SHOW PLUGINS/PRIVILEGES/PROCESSLIST/PROFILES/BINARY LOGS/ENGINE ... refuse a LIKE or WHERE as MySQL's grammar does, and 1381 is worded as MySQL's
- SHOW [GLOBAL|SESSION] STATUS and information_schema.GLOBAL_STATUS/SESSION_STATUS list MySQL 8.4's status variables in its order (session-only ones such as Last_query_cost and Compression not in GLOBAL; 66 were listed), and Com_* counts CALL, routine and event DDL, CREATE/DROP DATABASE, INSERT/REPLACE ... SELECT, multi-table UPDATE/DELETE, TRUNCATE, RENAME TABLE, PREPARE/EXECUTE/DEALLOCATE, XA, SIGNAL, HELP, LOAD DATA, CHECKSUM/REPAIR, SHOW CREATE of each kind and the other SHOW statements; SHOW GLOBAL STATUS read the session table
- SHOW PRIVILEGES lists MySQL 8.4's 73 privileges (static and dynamic) in its order, not 19
- SHOW EXTENDED [FULL] COLUMNS and SHOW EXTENDED INDEX|KEYS list InnoDB's hidden columns (DB_ROW_ID, DB_TRX_ID, DB_ROLL_PTR) and the key parts it appends to the clustered and secondary keys, and SHOW EXTENDED TABLES is accepted (they were syntax errors)
- CHECKSUM TABLE computes MySQL's checksum (each row's CRC-32 over InnoDB's record format, summed), so a table gives the same value on MySQL 8.4 and CobaltDB; it no longer holds and sorts every row
- REPAIR TABLE answers with InnoDB's note "The storage engine for the table doesn't support repair" (the indexes are still rebuilt); REPAIR/OPTIMIZE/ANALYZE TABLE of a view say "is not BASE TABLE"; table maintenance results name a temporary table as written
- ANALYZE TABLE ... UPDATE HISTOGRAM ON cols [WITH n BUCKETS] [MANUAL|AUTO UPDATE] [USING DATA 'json'] and DROP HISTOGRAM build MySQL 8.4's singleton and equi-height histograms (its bucket algorithm, value encodings and per-column messages, 1060/1690 errors) and keep them with the table; information_schema.COLUMN_STATISTICS lists them, so mysqldump's ANALYZE ... UPDATE HISTOGRAM statements round-trip; MODIFY/CHANGE/RENAME/DROP COLUMN and a single-column UNIQUE index drop a column's histogram (they were a syntax error and COLUMN_STATISTICS was empty)
- `->`/`->>` read a JSON-typed result column such as COLUMN_STATISTICS.HISTOGRAM (they returned NULL)
- CHECKSUM TABLE ... QUICK is NULL, as InnoDB keeps no live checksum
- SET PASSWORD [FOR user] = 'password' changes the account's password (it was accepted as a session variable and did nothing); any user may set its own, an unknown account is 1133
- HELP 'topic' answers MySQL's empty help result instead of a syntax error, and SHOW PROCEDURE|FUNCTION CODE gives MySQL release builds' 1289
- information_schema.CHARACTER_SETS and COLLATIONS (and SHOW CHARACTER SET / SHOW COLLATION) list MySQL 8.4's 41 character sets and 286 collations with their ids, defaults, SORTLEN and pad attributes, in MySQL's row order
- HANDLER statements (OPEN [AS alias], READ by index with FIRST/NEXT/PREV/LAST or = <= >= < > key values, WHERE and LIMIT, READ FIRST/NEXT in table order, CLOSE) run as in MySQL, with its 1109/1066/1176/1070/1347 errors and Com_ha_* counters
- Account statements read as MySQL's: DROP USER takes several accounts and drops none when one is missing, RENAME USER renames an account (grants kept), failures are 1396 "Operation CREATE USER failed for 'u'@'h'", and CREATE USER IF NOT EXISTS / DROP USER IF EXISTS leave notes 3163/3162
- ALTER TABLE's ALGORITHM and LOCK clauses are refused as MySQL 8.4 refuses them for the actions given (1845/1846: INSTANT for index and rebuild actions, INPLACE and LOCK=NONE for type changes and STORED columns, COPY with LOCK=NONE, ...), unknown values are 1800/1801, WITH/WITHOUT VALIDATION outside EXCHANGE PARTITION is 1221, ORDER BY must be the last action and an unquoted reserved word names no index or column there (DROP INDEX IF EXISTS is 1064, as in MySQL)
- CACHE INDEX and LOAD INDEX INTO CACHE answer as MySQL's InnoDB tables do (a note per table, 1284 for an unknown key cache); SHOW EVENTS takes FROM/IN a database; SHOW CREATE DATABASE IF NOT EXISTS writes `/*!32312 IF NOT EXISTS*/`; SHOW COLLATION's Sortlen and utf8mb3_general_ci's Default are MySQL's, and view columns report MySQL's privileges
- ALTER PROCEDURE/FUNCTION change the routine's characteristics (DETERMINISTIC is 1064 there, as in MySQL); routine names may be qualified by the database in CREATE, CALL and calls (db.f()); duplicate parameters are 1330, a function parameter mode and a function named like a reserved word or one of MySQL's function tokens (SUM, NOW, TRIM, ...) are 1064, and CREATE ... IF NOT EXISTS of an existing routine (1304), DROP EVENT IF EXISTS of a missing event (1305) and a function named like a native function (1585) leave MySQL's notes
- Views, triggers, routines and events keep the creating session's character_set_client and collation_connection (events also its sql_mode, under which their bodies run), reported by SHOW CREATE and information_schema; SHOW CREATE quotes identifiers with double quotes under ANSI_QUOTES and only where needed with sql_quote_show_create = 0, as MySQL does; information_schema.KEYWORDS lists MySQL 8.4's 734 keywords with their RESERVED flags
- SIGNAL refuses a condition declared for an error number (1646), an item set twice (1641), values other than literals and variables (1064) and MYSQL_ERRNO outside 1..65535 (1231); FETCH checks its variable count before reading a row (1328) and refuses user variables (1064); ROW_COUNT() is -1 after a failed statement, and GET DIAGNOSTICS ... ROW_COUNT reads the statement count (it was always 0)
- Procedure variables of DATE, TIME, DATETIME, DOUBLE, FLOAT and UNSIGNED types keep their type in expressions (d + 0 is 20240102, f + 0.2 is a DOUBLE sum, u - 2 is 1690), and SHOW CREATE PROCEDURE/FUNCTION print MySQL's form (DEFINER, quoted name, parameters and body as written, canonical RETURNS type with its character set, one line per characteristic)
- Triggers follow MySQL's rules: they fire in creation order (they fired by name) and CREATE TRIGGER takes FOLLOWS/PRECEDES (3011 for a trigger of another timing or event), kept across restarts and reported as ACTION_ORDER; NEW/OLD misuse is 1362/1363 and an unknown NEW/OLD column 1054 at CREATE; an existing trigger is 1359, a missing table 1146 and a temporary table 1361; a body writing a table whose statement fired it is 1442 in MySQL sessions; SHOW CREATE TRIGGER prints MySQL's DEFINER form. Stored programs refuse LOCK/UNLOCK, LOAD DATA, USE and CHECK (1314), and functions and triggers statements that commit (1422), dynamic SQL and FLUSH (1336), SET autocommit (1445) and SHOW/ANALYZE/OPTIMIZE (1415)
- EXECUTE of a prepared SELECT inside a procedure returns its rows as a result set of the CALL (they were dropped), and each statement of a procedure body starts a new diagnostics area, so SHOW WARNINGS after a CALL lists the last statement's conditions only, as in MySQL
- Stored functions refuse recursive calls (1424) and report a body that ends without RETURN as 1321; ENUM and SET types of parameters, RETURNS and DECLARE keep their quoted members (they were stored as ENUM(a,b)), so a RETURNS ENUM value outside its members is 1265; information_schema.PARAMETERS gives a type's CHARSET/COLLATE in CHARACTER_SET_NAME/COLLATION_NAME, not in DTD_IDENTIFIER
- A transaction rolled back from another goroutine (database/sql's context cancellation) could roll back an autocommit statement's implicit transaction that had the same ID instead, leaving its own row locks held until the next writer of the row timed out (1205 after 50 s); implicit transactions now take IDs from a range of their own
- PREPARE refuses the statements MySQL's prepared statement protocol does not take (START TRANSACTION, SAVEPOINT, LOCK TABLES, USE, stored program DDL, XA, SHOW WARNINGS, CHECK TABLE, LOAD DATA, PREPARE/EXECUTE/DEALLOCATE themselves; 1295), empty text (1065) and a variable holding no text (1064), and resolves CALL's procedure (1305); EXECUTE takes only integer LIMIT/OFFSET values (1210, 1690 for a negative one, NULL as 0), and CAST(? AS SIGNED) of a text with junk warns 1292 as MySQL does
- Stored procedures, functions and triggers are checked when they are created, as MySQL does: a variable, condition, cursor or handler declared twice in a block (1331/1332/1333/1413), declarations out of order (1337/1338), LEAVE/ITERATE of no enclosing label (1308), a redefined label (1309) or unmatched end label (1310), RETURN outside a function (1313), a function without RETURN (1320) or returning a result set (1415, triggers too), an undeclared cursor (1324) or condition (1319) and SQLSTATE class '00' (1407); such definitions were stored and failed only when run, if at all. FETCH into the wrong number of variables is 1328, a CALL passing a non-variable to an OUT/INOUT parameter 1414, a repeated CREATE PROCEDURE 1304, and cursor state errors carry 1325/1326
- CREATE VIEW ... WITH CHECK OPTION of a view that is not updatable (UNION, DISTINCT, LIMIT, outer joins, TEMPTABLE, a WHERE subquery of its own table, no column read) is 1368, a BEFORE/AFTER trigger on a view 1347 and a view column list of another width 1353, as in MySQL; a view reading no column reports IS_UPDATABLE NO
- GROUPING() takes several arguments (MySQL's bit mask), works in ORDER BY of a WITH ROLLUP query and is 0 inside an aggregate (SUM(GROUPING(a))); it is 1111 without WITH ROLLUP or in WHERE/ON/GROUP BY, and 3602 for an argument that is no GROUP BY expression. GROUP BY naming an aggregate or window select item by alias or position is 1056 "Can't group on 'c'"
- SELECT ... INTO @v assigns from a parenthesized query, a WITH query and a set operation's result (INTO at the end of its last operand: 1172 for more than one row), and may precede FOR UPDATE; INTO inside a subquery, derived table, CTE or another set operation operand is 3954. These forms were ignored or ran as plain queries
- An aggregate inside another aggregate or in GROUP BY is 1111, a window function in GROUP BY, HAVING or an aggregate's arguments 3593, and one in a window's specification 3595, as in MySQL; they failed with "FUNCTION sum does not exist" or ran (`AVG(SUM(a) OVER ())` returned NULL)
- `UPDATE t SET q.col = ...` with a qualifier that is not the table's name (its alias when it has one, as written) is 1054 as in MySQL; it was dropped or applied anyway. DEFAULT(col) of an unknown column or table is 1054 (it was NULL), and an INSERT column list takes table-qualified names (`t.c`, `db.t.c`), others 1054
- `SELECT DISTINCT ALL` (either order) is 1221, `VALUES ROW()` 3942, a VALUES row of another width names its row in 1136, and each SQL_NO_CACHE modifier raises warning 1681, as in MySQL
- Partition definitions are checked as in MySQL: PARTITIONS 0 (1504) and past 8192 (1499), VALUES clauses the type does not take (1480), RANGE/LIST partitions without VALUES, repeated names (1517), RANGE bounds that do not increase (1493) or MAXVALUE before the last (1481), LIST values defined twice (1495, also by ADD PARTITION), unknown columns (1488, 1054 'partition function'), and in MySQL sessions non-integer columns partitioned by value (1659) and primary or unique keys missing a partitioning column (1503, also CREATE UNIQUE INDEX); such tables were created and misrouted rows

## [0.15.0] - 2026-12-27

### Added

- **MySQL v4 binlog decoder & GTID-idempotent ROW applier (`P06.2`):**
  - `pkg/binlog`: Added `DecodeQueryBody`, `DecodeTableMapBody`,
    `DecodeRowsV2Body`, `ParseGTIDSet`, and `Applier` (`ApplyEvent`,
    `ApplySegment`, `ApplyIndex`) for GTID-idempotent replay of MySQL v4
    ROW-format binlogs.
  - `pkg/engine`: Added `DB.ApplyBinlogDir` and `DB.ApplyBinlogSegment` to
    replay verified binlog segments directly into a CobaltDB database.
  - `cmd/cobaltdb-cli`: Added `binlog-apply` subcommand
    (`-binlog-dir <dir> | -segment <file> [-base binlog] [-start-pos N] [-executed-gtid <set>]`)
    for offline PITR and binlog replay.

### Fixed

- `pkg/binlog`: Encoded `VARCHAR` length prefixes in `WRITE`/`UPDATE`/`DELETE_ROWS_EVENTv2`
  according to `TABLE_MAP` column metadata (`maxLen >= 256` -> 2-byte length),
  matching the MySQL v4 binlog wire specification.

- A key naming a column twice (`KEY (a, a)`, `PRIMARY KEY (a, A)`, FULLTEXT too) is 1060 as in MySQL; it was created with the column repeated
- Rows compared with values of another width are 1241 ("Operand should contain N column(s)") as in MySQL, not a syntax error, and rows nested in rows compare as rows: `(1, (2, 3)) = (1, (2, 3))` failed
- `FOR UPDATE/SHARE OF` a name that is no table of the query block (an aliased table by its alias) is 3568 and one named twice 3569, as in MySQL; they were ignored
- Named windows give MySQL's errors: an undefined window (3579), a cycle (3580), PARTITION BY over another window (3581), inheriting a framed window (3582) or a second ORDER BY (3583), and a name defined twice in one WINDOW clause (3591); they failed to parse or picked a definition
- `SELECT DISTINCT ... ORDER BY` a column the select list does not hold is 3065 in MySQL protocol sessions, as in MySQL; the rows came back sorted by an arbitrary row's value
- `ON DUPLICATE KEY UPDATE` assigning a column the table (or the view written) lacks, or one qualified by another name, is 1054 as in MySQL; it was ignored, also for conflicting rows. `INSERT`/`REPLACE DELAYED` warn 3005 as MySQL does
- A column with several `CHECK` constraints keeps every one, as MySQL does: the second replaced the first in `CREATE TABLE`, and `ALTER TABLE ADD/MODIFY/CHANGE` also dropped a `NOT ENFORCED` one
- `ENGINE=` naming an engine MySQL does not have is 1286 (warnings 1286/1266 without `NO_ENGINE_SUBSTITUTION`); `AUTO_INCREMENT` on a column that is no integer (VARCHAR, DECIMAL, DATE, ENUM, ...) is 1063; `FULLTEXT` keys over columns without characters are 1283 (JSON 3152); `CREATE TABLE ... LIKE` of a missing table names it in its 1146
- `ALTER TABLE ... ADD PRIMARY KEY` naming the table's own primary key, and `MODIFY`/`CHANGE col ... PRIMARY KEY` of its key column, are refused with 1068 as in MySQL; they were silently accepted
- information_schema has MySQL 8.4's `TABLES_EXTENSIONS`, `COLUMNS_EXTENSIONS`, `TABLE_CONSTRAINTS_EXTENSIONS`, `SCHEMATA_EXTENSIONS`, `VIEW_ROUTINE_USAGE`, `USER_ATTRIBUTES` and `INNODB_FT_DEFAULT_STOPWORD`, and the (empty) role, `PROFILING` and `OPTIMIZER_TRACE` tables, with MySQL's column types; they were 1146
- `SET lc_time_names` takes MySQL's 111 locales by name or id (1649 for others) and `DATE_FORMAT`'s `%M %b %W %a`, `DAYNAME` and `MONTHNAME` write that locale's names; `SET sql_mode` takes MySQL's bit mask (`SET @@session.sql_mode=1168113696`, as mysqlbinlog writes it; 3899 for removed modes' bits, 1232 for a fractional value) and `NOT_USED`, and the character set and collation variables take a collation id (`character_set_client=255`)
- `CONVERT_TZ(..., 'SYSTEM', ...)` reads the server's system zone (UTC unless `DefaultTimeZone` sets another), as `@@system_time_zone` reports, instead of the host's local zone, and offsets outside MySQL's -13:59 to +14:00 give NULL
- `SHOW STORAGE ENGINES` (a synonym of SHOW ENGINES) and `SHOW REPLICAS` (an empty list with MySQL's columns) parse; they were syntax errors
- About 480 MySQL system variables the server has no setting of its own for (`@@innodb_flush_method`, `@@ft_min_word_len`, `@@optimizer_switch`, `@@lc_time_names`, ...) read MySQL 8.4's default values instead of NULL and are listed by SHOW VARIABLES and `information_schema.*_VARIABLES`; SHOW VARIABLES sorts names in MySQL's byte order and writes every MySQL switch as ON/OFF; `@@identity` is the session's LAST_INSERT_ID() and `@@pseudo_thread_id` its connection id
- `GTID_SUBSET` and `GTID_SUBTRACT` are implemented with MySQL 8.4's GTID set grammar (tags, whitespace, empty intervals) and output form, `WAIT_FOR_EXECUTED_GTID_SET` fails with 3062 as on a server with GTID_MODE = OFF, and `SOURCE_POS_WAIT`/`MASTER_POS_WAIT` return NULL; they were unknown functions (1305)
- Spatial distance functions take every unit of MySQL's `information_schema.ST_UNITS_OF_MEASURE` (now served, 47 units such as 'nautical mile' or 'US survey foot', case ignored), give NULL for a NULL unit and error 3902 for an unknown one; `ST_FrechetDistance` and `ST_HausdorffDistance` accept the unit argument and compute geographic (SRID 4326) distances instead of refusing them; geographic distances use EPSG's degree and correctly rounded trigonometry, so their last digits are MySQL 8.4's
- `_binary X'..'` (and `_binary 0x..`) is a binary string, not a hex literal, as in MySQL: `_binary X'31' + 1` is 2, `_binary X'40404040' | X'01020304'` works on bytes ('ABCD') and `>>`/`~` keep its length; items written with an introducer are named as written (`_binary X'41'`, `_utf8mb4'a' = 'a'`), and SHOW CREATE TABLE prints binary literals as MySQL does (`_binary'?\0'`)
- CREATE TABLE ... AS SELECT types integer arithmetic over UNSIGNED columns by MySQL's display lengths (`a + 1` of a TINYINT UNSIGNED is int unsigned, not bigint unsigned; a signed column beside an unsigned operand counts its digits, `i + c` is int unsigned) and `-u` of an UNSIGNED column as a signed integer (it was text)
- MIN/MAX of a TIME column keep its type in date functions, casts and interval arithmetic, also in grouped rows (`CAST(MAX(tm) AS DATETIME)` is today plus the time and `MAX(tm) + INTERVAL 1 HOUR` a TIME; both were NULL)
- Two strings shaped like dates of different lengths compare as strings when neither operand is a DATE/DATETIME/TIME (`'2024-01-02' = '2024-01-02 00:00:00'` is false, as in MySQL); a date still equals the midnight date-time against a temporal operand
- ORDER BY of MAX/MIN of an ENUM column in a grouped query sorts by the members' positions, as MySQL's temporary table keeps the ENUM type
- Numeric aggregates read a hex literal as its number and an IF/CASE choosing one as a DOUBLE (`SUM(0x41)` over four rows is 260, `AVG(IF(a, id, 0x41))` 18), also inside CAST, and an outer aggregate in a subquery reads a DATE/DATETIME column as its number (`(SELECT SUM(t1.d) FROM t2 ...)`)
- GREATEST/LEAST of a DATE/DATETIME column and a non-temporal argument are a string, read in arithmetic, IN lists with numbers and BETWEEN with a number bound as the chosen date's DOUBLE, 0 for a value that names no date (`LEAST(2.5, d) + 0` is 0, `GREATEST(2.5, d) + 0` is 20240131000000), as in MySQL

## [0.14.0] - 2026-12-27

### Added

- **MySQL 8.4 parity (`#20`):** Exposed `@@authentication_policy` (`*,,`) in
  server variables and `information_schema.GLOBAL_VARIABLES`.

### Changed

- **Breaking (MySQL 8.4 parity, `#15–18`):** `DefaultTransactionIsolation`
  (`@@GLOBAL.transaction_isolation`) is now `REPEATABLE-READ` instead of
  `READ-COMMITTED`, so plain `START TRANSACTION` pins a consistent read view
  on first read by default. Servers can opt back into `READ-COMMITTED` via
  `-transaction-isolation=READ-COMMITTED` or `SET GLOBAL/SESSION TRANSACTION
  ISOLATION LEVEL READ COMMITTED`.
- **Breaking (MySQL 8.4 parity, `#32`):** `QUALIFY` and `TABLESAMPLE` are
  now reserved keywords (backtick-quoting continues to work), `MASTER_BIND`
  is non-reserved as in MySQL 8.4, and unquoted identifiers starting with
  `$` that contain another `$` (such as `$a$` or `$$`) are rejected with a
  syntax error (`1064`).

### Fixed

- JSON functions embed an IF/CASE/IFNULL/COALESCE of JSON values as JSON, not as strings, and an IF/CASE value with the scale of the DECIMAL branch it came from (`JSON_ARRAYAGG(CASE WHEN id THEN b ELSE -1 END)` writes -3.00)
- A string IN a list mixing numbers with a DATETIME column compares the column's text as a string (`'2024-01-31' IN (d, 1)` is false), a number IN such a list compares with the column's number, and COALESCE/IFNULL of JSON values counts as a JSON condition (`WHERE COALESCE(j, NULL)`)
- A character column IN a list holding a DATE/DATETIME column compares the list as date-times, text naming no date being the zero date (`s IN (d, 'x')` holds for 'abc', as in MySQL)
- A hex literal IN a list mixing numbers and strings compares with each item by its type (`0x41 IN ('x', 0)` is false)
- CASE/IF/IFNULL/COALESCE/NULLIF/GREATEST/LEAST of TRUE embed in JSON as 1, as MySQL types them as integers (`JSON_ARRAY(CASE WHEN b THEN TRUE ELSE 1 END)` is `[1]`)
- XOR is a truth value like AND/OR (`JSON_ARRAY(1 XOR 0)` is `[true]`), and CREATE TABLE ... SELECT makes an XOR of NOT NULL operands NOT NULL
- A DATE/DATETIME column next to a DECIMAL or in a division keeps MySQL's DECIMAL digits (`CONCAT(d % b)` is `1.00`, `d / 1` has four decimals), and SUM/AVG of DATE_ADD/DATE_SUB of a string add its date-time number as a DOUBLE
- BETWEEN aggregates its three operands' collations, so a binary or JSON column wins over a case-insensitive one (`s BETWEEN j AND '~'` compares bytes), and reads a JSON extraction as its JSON text next to text bounds (`j->'$.k' BETWEEN 'a' AND 'z'` is false for "v")
- In an IN list with a JSON item a DATETIME value compares as a JSON date-time, so `d IN (j, '2024-02-29 10:00:00')` no longer matches the string
- A WHERE condition whose value is an exact DECIMAL (`WHERE 20240131000000 / 1.50`) or a BIGINT UNSIGNED past BIGINT is true when non-zero; it matched no row
- JSON values of GREATEST/LEAST of a date and a non-date keep the function's digits (`JSON_ARRAY(GREATEST(d, 0))` is `["2024-01-31 00:00:00"]`)
- A text column compared with a DATE/DATETIME column reads its text as a date-time, the zero date when it names none (`s >= d` is false for 'abc'), and a text value BETWEEN such a column and text or NULL compares date-times
- Minus of a DATE/DATETIME/TIME value is a DOUBLE, as in MySQL (`JSON_ARRAY(-d)` is `[-20240131000000.0]`)
- GROUP_CONCAT writes an IF/CASE/IFNULL/COALESCE of exact numbers with the expression's scale, the widest branch's (`GROUP_CONCAT(IF(a, 0, 2.5))` is `0.0,2.5`)
- A binary string compared with a JSON value is an opaque JSON value, which MySQL ranks after every other type (`0x41 >= j` holds)
- SUM/AVG(DISTINCT) of text values count each number once, as MySQL keys the values by the sum's type (`SUM(DISTINCT CONCAT(d))` adds 2024 once for two dates of 2024), and a DISTINCT GREATEST/LEAST/COALESCE/IFNULL argument is read by its text
- A DATE/DATETIME/TIME column in a division is a DECIMAL of its digits: `d / 3` keeps its exact digits and `1 / d` is zero, so `WHERE -id / d` matches no row, as in MySQL
- A DATE/DATETIME value compared with a JSON value is a JSON date-time, which MySQL sorts after every document (`d >= j` holds for objects and arrays; it compared as a string)
- A TIME compared with a DATE/DATETIME, or beside one in GREATEST/LEAST, is the date-time it is on the statement's day, as in MySQL (`DATE(d) < TIME(d)` holds for a past d; the texts were compared)
- A DATE/DATETIME column BETWEEN bounds none of which converts to the column's type (a number naming no date, 0, another column) compares the column as its number, as MySQL does: `d BETWEEN 0 AND 99999999999999` and `d BETWEEN b AND 9223372036854775807` hold (they were false)
- GREATEST of a date and an argument that is no date returns the date with the function's digits (`GREATEST(d, 'abc')` is '2024-01-31 00:00:00.000000', `GREATEST(d, 5)` the date), as MySQL compares them; it returned the other argument
- GREATEST/LEAST with a JSON argument compare every argument as text, the JSON one as its JSON text (`LEAST(5, j->'$.k')` of "v" is '"v"'), HEX of a JSON extraction is its text's hex (`HEX(j->'$.k')` of 1 is 31), and an IN list holding a JSON column compares every item as JSON (`1 IN (j, TRUE)` is false)
- SUM, AVG, STD and BIT_* of a DATE/DATETIME/TIME expression (DATE(d), d + INTERVAL 1 DAY, CAST AS DATE, GREATEST(d, ...), COALESCE(d, d2)) add its number as of a temporal column: SUM(DATE(d)) added years
- A regular expression function over an LPAD/RPAD of a constant NULL or negative length (or REPEAT of such a count) returns NULL instead of 3995, as MySQL folds the call before checking character sets.
- An UPDATE changing a unique key writes its rows in the order MySQL reads them through the WHERE's index range, so `UPDATE t SET a = b, b = a WHERE a > 2` frees a value before the row taking it, and 1062 names the value MySQL names.
- A strict multi-table UPDATE or DELETE fails with 1292 when its first table's own condition meets text MySQL refuses as a number (`UPDATE a JOIN b ON ... WHERE a.s = 5` over a row 'abc'), also for a row that joins nothing, when MySQL reads that table first (its filter estimate leaves about one row); the join ran it quietly.
- A derived set operation column whose first branch is NULL takes a later branch's DECIMAL type, and two DECIMAL branches make the wider type (`SELECT * FROM (SELECT d ... UNION SELECT CAST(-3.5 AS DECIMAL(5,3))) w` gives -3.500); MIN/MAX of a date column count as dates when deciding a set operation's string columns, so `u UNION d UNION MAX(dt)` writes 5 and -3.50 as MySQL does.
- An ORDER BY of constants only (`SELECT '' AS k, t ... ORDER BY 1 LIMIT 1`) returns rows in scan order, as MySQL drops it; the filesort emulation sorted them.
- IF, CASE, IFNULL and COALESCE items of a set operation branch follow MySQL there: written into a string column with the chosen argument's own digits (`IFNULL(d, 0) UNION ALL SELECT 'x'` gives `0` and `-3.50`), and in other columns numbers of a DECIMAL of the widest branch, so `IF(c, d, 0) UNION SELECT -3.5` no longer returns -3.5 twice and a DOUBLE or wider DECIMAL column no longer gets the branch's text.
- In MySQL sessions `ORDER BY` of a TEXT/BLOB column (or a sort reading one) leaves tied rows as MySQL 8.4's filesort does: such sorts take no bounded queue, a TEXT key sorts like a VARCHAR one, and `WHERE id <> v` on the primary key is estimated as the ranges around v (`ORDER BY t LIMIT 3` returned the tied rows in scan order).
- SUM/AVG(DISTINCT) of a DOUBLE argument add the distinct values in ascending order, as MySQL's sorted tree gives them, on every path: `AVG(DISTINCT ROUND(f, 1))` is -198.14 where first-appearance order gave -198.14000000000001.
- STD/VARIANCE/BIT_*/JSON_ARRAYAGG/JSON_OBJECTAGG(DISTINCT ...) and GROUP_CONCAT(ALL ...) are syntax errors (1064), and SUM/AVG/COUNT(DISTINCT ...) OVER and GROUP_CONCAT(...) OVER are 1235, as in MySQL; the window forms silently ignored DISTINCT.
- A derived table's (or CTE's) FLOAT/DOUBLE/REAL columns and DOUBLE expressions stay approximate in the outer query: SUM(x) of 0.1 and 0.2 is 0.30000000000000004, as in MySQL (it was rounded to 0.3), and a FLOAT column prints as a float in string contexts.
- GROUP_CONCAT over a derived table writes DECIMAL values at their scale and FLOAT values with their float digits, as CONCAT does.
- A set operation column that is a string over the whole operation (a number branch beside a temporal one) stores each number with its own branch's digits, as MySQL types the columns over every branch: `SELECT 123456 ... UNION SELECT 2.5 UNION SELECT tm ...` keeps '123456' and `d EXCEPT ALL 0.125 UNION ALL dt` keeps '1.5' (an inner DECIMAL node's scale gave '123456.0' and '1.500').
- A derived set operation whose DATE, DATETIME or TIME branch read no rows still returns its number branch's values as text, as MySQL types TIME UNION DOUBLE as VARCHAR (`SELECT * FROM (SELECT tm ... WHERE false UNION SELECT f ...) w` went out as DOUBLE).
- A set operation whose first branch is an INT UNSIGNED or DECIMAL column and a later branch a case-insensitive text column compares and sorts under the text's collation, as MySQL aggregates them: `SELECT u ... UNION SELECT t ...` keeps 't1' and 'T1' as one row (the number column's type marker hid the collation).
- A set operation column whose branches mix a DATE with a DATETIME or TIME no longer widens the DATE values when another branch makes the column text: MySQL types the columns over all branches at once, so `SELECT dt ... UNION ALL SELECT ts ... UNION SELECT c ...` keeps '2023-05-05' as written, and a DATE and its midnight DATETIME stay two rows (they became '2023-05-05 00:00:00' and were merged), at the top level, streamed, in derived tables and in CTEs.
- A DECIMAL item of a set operation branch whose column is text keeps the digits MySQL stores: `SELECT SUM(d) ... UNION SELECT 'B'` of a DECIMAL(6,2) is '-3.50', AVG(d) and d / 3 have nine fraction digits, and an aliased item or a derived table's branch is converted the same way (they came out as '-3.5', '-3.500000' and '-1.166667').
- A single-table SELECT whose WHERE bounds the first column of several indexes reads in the order of the one covering the statement, as MySQL reads its range (`SELECT c2 FROM t WHERE c3 < 1` with KEY (c3, c2) and KEY (c3, c1)), instead of table order.
- MySQL sessions refuse a HAVING column that is neither in the select list, the GROUP BY list nor an outer query (`SELECT a FROM t HAVING b > 5`) with MySQL's 1054 "Unknown column 'b' in 'having clause'", over tables, derived tables, views and CTEs and in nested query blocks; such queries used to filter on the column. In a join, a bare HAVING name that two tables have reads the select item of that column (`SELECT x.a ... HAVING a > 1`), as MySQL resolves it, instead of failing as ambiguous.
- A derived table sharing its alias with a base table of the same FROM clause (`FROM t1 t, (SELECT 2 b) t`) resolves each `t.x` to the table that has x, as MySQL does: `t.b` read the base table's first column, `t.a` was 1054 and `t.*` returned the base table twice; a name both tables have is 1052, and result metadata follows the derived table's types.
- UPDATE/DELETE ... LIMIT and UPDATE IGNORE read a WHERE `NOT (a < 3)` through the range of a's index, as MySQL's range optimizer reads it (`a >= 3`), so the rows and the duplicates they meet match MySQL's.
- A top-level INTERSECT or EXCEPT reports a column NOT NULL only where every branch below it is, nested operations and parenthesized ones included (`w EXCEPT (w INTERSECT v)` is nullable in MySQL's metadata), while under a top-level UNION a nested operation keeps its operator's rule.
- `TIME + INTERVAL n DAY` (and other units of days or more) is typed DATETIME with the TIME's fractional digits, smaller units TIME, as MySQL types it, so a set operation of it with a DATE column is DATETIME(2) instead of TEXT; a parenthesized set operation branch, `(SELECT -5 ... LIMIT 2)`, is typed by its query (varchar(9) beside a VARCHAR(9), not bigint), an INT function beside a character type counts 11 characters, and an integer literal beside a CHAR column is CHAR of its text length (1 UNION CHAR(3) is char(3)).
- A set operation's numbers beside a date or time column, or beside a text branch that returned no rows (a WHERE or INTERSECT dropped them), come back as text and sort as text, as MySQL's string column holds them (DATE UNION INT sorted -3 before -1; a derived DECIMAL UNION CHAR of an empty CHAR branch returned DOUBLE 1.5 for '1.50'); string literal branches of derived set operations are typed VARCHAR.
- A set operation column with a number beside a character or temporal type is a string of the number's display length, as MySQL makes it (INT UNION VARCHAR(3) is varchar(11), DECIMAL(6,2) varchar(8), DOUBLE varchar(22), CHAR beside a CHAR, MEDIUMTEXT beside a TEXT, FLOAT UNION DATE varchar(12)); the column was typed by its values, so clients got BIGINT or DOUBLE metadata for text values. Set operation branches in parentheses are checked under ONLY_FULL_GROUP_BY too.
- Set operation FLOAT merges follow MySQL's order (BIGINT or an integer literal before a FLOAT makes DOUBLE, after it FLOAT), FLOAT(M,D) merges as a FLOAT, and a YEAR merges as a four-digit integer: the other integer's type (YEAR UNION SMALLINT is smallint), DECIMAL(4+s,s) beside a DECIMAL, FLOAT beside a FLOAT, VARCHAR(4) beside a character type and VARCHAR(10) beside a date (untyped before).
- Set operation columns with a TEXT type beside character types take the text type holding the longest length at four bytes a character, as MySQL makes them (TEXT UNION TEXT or VARCHAR or NULL is MEDIUMTEXT, TINYTEXT UNION VARCHAR(5) TEXT, MEDIUMTEXT LONGTEXT; they were untyped), and a DATE, DATETIME or TIME beside a character type or an integer literal is a VARCHAR of its display length (CHAR beside a CHAR): DATE UNION VARCHAR(3) is varchar(10), DATETIME(2) varchar(22).
- More set operation columns get MySQL's types: a TIME beside a DATE or DATETIME is DATETIME(fsp), its values that time on the statement's day (VARCHAR before); FLOAT stays FLOAT beside TINYINT, SMALLINT, MEDIUMINT, BIGINT and integer literals and is DOUBLE beside INT and DECIMAL, and DOUBLE beside any number is DOUBLE; integer types of different signedness make the smallest signed type holding both (TINYINT UNSIGNED with TINYINT is SMALLINT, INT UNSIGNED with INT BIGINT, BIGINT UNSIGNED with BIGINT DECIMAL(20,0)); declared types such as `TINYINT UNSIGNED` were not recognized at all. INTERSECT columns of a derived table, a CTE, a nested set operation or CREATE TABLE ... SELECT are NOT NULL where either side's column is and EXCEPT columns where the left side's is (every branch's before), while a top-level result's metadata stays NOT NULL only where every operand of its own operator chain is, as MySQL sends it.
- A set operation column the first branch gives no collation (a string literal, a number) takes a later branch's column collation, so `'B' UNION ALL e` of a case-insensitive column compares and sorts folded, and `ORDER BY n` over a derived table or CTE whose column a star expanded into folds like `ORDER BY name` (it sorted byte-wise).
- ONLY_FULL_GROUP_BY checks every branch of a set operation in a derived table, a CTE body, INSERT ... SELECT and CREATE TABLE ... SELECT (none was checked; the query ran or failed later with another error), without "CTE w:" before MySQL's 1140/1055 message, and leaves a branch width mismatch to its 1222.
- A CTE body may start with a parenthesized query (`WITH w AS ((SELECT ... LIMIT 3) UNION SELECT ...)` was 1064), and CREATE TABLE ... AS may (`CREATE TABLE t AS (SELECT ...) UNION SELECT ...`).
- Set operation columns get MySQL's types: CHAR/VARCHAR branches and string literals make VARCHAR of the longest length (CHAR when every branch is CHAR) instead of TEXT, and an integer literal counts by its digits beside a DECIMAL (DECIMAL(5,2) UNION 123456 is DECIMAL(8,2), not 12 digits) and by its text length beside a character type; a CTE whose body is a set operation is typed like a derived one instead of by its values (a DECIMAL went out DOUBLE, a DATE as VARCHAR); ENUM and SET columns become VARCHARs of their display length (CHAR beside a CHAR), and one that stays an ENUM beside NULL branches sorts by position in a top-level set operation's ORDER BY, as in MySQL.
- UNION/INTERSECT/EXCEPT results (top-level, derived, a CTE's body) send a column NOT NULL when every branch's column is, as MySQL does (SELECT a FROM t UNION SELECT 3 went out nullable), and CREATE TABLE ... AS of one makes such columns NOT NULL; a LIMIT or OFFSET on a set operation branch other than the last is a syntax error (1064), as in MySQL, instead of limiting that branch.
- UPDATE/DELETE ... LIMIT and UPDATE IGNORE read their rows through the range of the secondary index their WHERE bounds (a comparison, IN list, BETWEEN, LIKE prefix or an OR of them on the index's first column), as MySQL does, whichever index covers the key columns: DELETE FROM t WHERE b = 5 OR b < 2 LIMIT 1 deletes the row of the smallest b.
- WITH queries send their columns' NOT NULL and table metadata over the MySQL protocol (they had none, so even a joined base table's primary key went out nullable), reading plain CTEs, a CTE reading another and CTE column lists as derived tables; a derived table selecting a star (SELECT * FROM (SELECT * FROM t) d) keeps its columns' NOT NULL flags too, and CREATE TABLE ... AS of either makes those columns NOT NULL as MySQL does.
- Derived tables, CTEs, a WITH statement's main query, derived set operation branches and scalar subqueries without ORDER BY read their rows in a covering secondary index's order, as MySQL reads each query block: SELECT * FROM (SELECT id FROM t) d, (SELECT id FROM t LIMIT 1) and (SELECT GROUP_CONCAT(id) FROM t) follow KEY (a) as the plain SELECT does.
- INSERT ... SELECT and REPLACE ... SELECT without ORDER BY insert the source's rows in the order MySQL reads them through a covering secondary index (INSERT INTO log (v) SELECT a FROM t with KEY (a) numbers the rows in a order), and SELECT * follows that order when an index holds every column with the primary key.
- UPDATE/DELETE ... LIMIT without ORDER BY and UPDATE IGNORE change rows in the order MySQL's change reads them again: DELETE FROM t LIMIT 2 deletes the first two rows in primary key order, and UPDATE IGNORE t SET a = a + 2 over a unique a lets a row take a value an earlier row gave up. Since the covering index scan order of SELECT, their row picks (a SELECT of the key columns) followed the order of a covering secondary index; they now follow it only when their WHERE names that index's first column, as MySQL reads such a WHERE through the index's range.
- A DATE/DATETIME/TIMESTAMP compared with a hex literal, or with a constant string function of one (CONCAT(0x31), CONCAT_WS(0x41, 1)), checks it as its bytes in MySQL sessions: d = 0x31 fails with 1525 ("Incorrect DATE value: '1'") as in MySQL 8.4 instead of comparing false, and d = 0x323031322D31322D3031 matches 2012-12-01.
- Integer arithmetic, negation and ROUND/TRUNCATE/ABS/MOD of integers count as integers next to a DECIMAL, so ROUND(100 * 100, 2) % b and (100 * 100) % 0.000000004356 are exact DECIMAL remainders (0.000000004060) instead of fmod of doubles (0.000000004059).
- DECIMAL products follow MySQL's decimal_mul when the operands need more than nine nine-digit words (integer words from their digits, fraction words from their declared scales): whole low fraction words are dropped from the operands first, so (-2.25 + 0.333333333333) * (d - -2.25) of a DECIMAL(65,30) d with 35 integer digits prints MySQL's ...316773388 instead of the exactly rounded ...316774979, and d * 1234567890.000000000000000001 loses the literal's 1e-18 as in MySQL.
- A window SUM/AVG of a constant DECIMAL argument built with builtin functions (AVG(0.1 / TRUNCATE(1.5, 5)) OVER ()) adds the whole values, as MySQL evaluates constants without storing them in its window table, and a window SUM is returned at its scale (SUM(...) OVER () * 100000000 is 6667000.00000, not 6666666.66667).
- ONLY_FULL_GROUP_BY reports the SELECT list (window arguments included) before ORDER BY and the window PARTITION BY/ORDER BY clauses, as MySQL does: SELECT id, SUM(n) OVER (ORDER BY id), AVG(n) FROM g names expression #1 of the SELECT list in its 1140.
- An ALTER TABLE whose ADD CHECK names a column the statement drops or renames fails with MySQL's 1054 ("Unknown column 'b' in 'check constraint t_chk_2 expression'") before any row is converted, so a MODIFY in the same statement whose conversion would fail no longer reports first; unnamed checks take the names MySQL gives them (past the highest t_chk_N the statement keeps).
- GROUP BY over the leading columns of an index with a WHERE on other columns (none leading another key) meets its groups in index order without an ORDER BY too, as MySQL's filtered index scan does.
- ONLY_FULL_GROUP_BY counts a nullable UNIQUE key as determining its row when the WHERE (or an inner join's ON) rejects NULL for its columns, and an outer join's ON does so for the null-supplying table: SELECT nu, label FROM g WHERE nu IS NOT NULL GROUP BY nu (also nu > 0, nu NOT BETWEEN ..., nu LIKE ...) runs as in MySQL 8.4 instead of failing with 1055.
- An ORDER BY that a covering index leading with its columns serves (MySQL 8.4 reads that index instead of sorting) leaves tied rows in the index's order in MySQL sessions: SELECT d, id FROM t ORDER BY d over KEY (d, x) lists equal d values by x, and ORDER BY d DESC reverses them as a backward scan does. Ties came in primary key order. An ORDER BY of one column with LIMIT keeps its ordered index walk and its former ties.
- GROUP BY in MySQL sessions meets its rows in the order MySQL 8.4 reads them: a grouping through an index takes the index's order inside each group (GROUP BY c3 over KEY (c3, c1) concatenates in c1 order) and, for a descending key part, gives the groups last value first; a grouping MySQL does in a temporary table reads the covering index, which decides the groups' order, a case-insensitive group's spelling and GROUP_CONCAT's order; a sort-based grouping (GROUP_CONCAT) sorts the rows the covering index scan gives; and a GROUP BY of the primary key or a NOT NULL unique key without aggregates is dropped as MySQL drops it. Groups came in primary key or ascending key order. The orderings that hold every row (and the ungrouped aggregates' below) apply to tables of up to 16,384 rows.
- MySQL sessions return a single-table SELECT without ORDER BY in the order of the covering secondary index MySQL 8.4 reads it through (the covering index with the shortest key; ties by primary key): SELECT id FROM t with KEY (g) lists the ids in g order, and SELECT name FROM t with KEY (name) lists the names in order; DISTINCT and merged views follow it too. The rows came in primary key order. Ungrouped aggregates whose value depends on the order meet their rows the same way: GROUP_CONCAT without ORDER BY, JSON_ARRAYAGG, VARIANCE/STD, and SUM/AVG of a DOUBLE column (their last digits).
- String function results go up to max_allowed_packet (64 MiB), as in MySQL 8.4. Past it, REPEAT, SPACE, LPAD, RPAD, CONCAT, CONCAT_WS, REPLACE, INSERT, QUOTE, TO_BASE64, EXPORT_SET (by MySQL's length estimate) and the JSON functions that build documents return NULL with warning 1301, and LPAD/RPAD count the padded characters at four bytes. Results were cut at 10 MiB: REPEAT/SPACE/LPAD/RPAD returned NULL without a warning, and CONCAT/CONCAT_WS/REPLACE failed with 1105.
- MEMBER OF compares a JSON-typed value as a document (CAST('[1]' AS JSON) MEMBER OF ('[[1]]') is 1, it was 0) and a binary string as MySQL's opaque value. CAST(binary AS JSON) MEMBER OF (...) failed with 1105.
- JSON_OBJECTAGG of a NULL key fails with 3158 and of a binary key with 3144, and JSON_OBJECT of a binary key with 3144, as in MySQL 8.4. Such rows were skipped or their keys read as text.
- A binary string embedded in JSON (JSON_ARRAY, JSON_OBJECT, JSON_SET and friends, JSON_ARRAYAGG/JSON_OBJECTAGG, CAST AS JSON) is MySQL's opaque value, written "base64:typeN:..." with the value's field type (15 VARBINARY and binary expressions, 254 BINARY, 249-252 the BLOB types, 16 BIT). A geometry is embedded as its GeoJSON. The bytes were embedded as text, and a geometry as plain base64.
- Columns of derived tables, views, CTEs and set operations that read a BINARY/VARBINARY/BLOB column, a hex literal or CAST AS BINARY stay binary strings. Bit operators, BIT_COUNT, LIKE and the JSON embedding read their bytes, which were read as numbers.
- ST_X, ST_Y, ST_Latitude, ST_Longitude, ST_Distance, ST_Area, ST_Length and the other spatial measurements are DOUBLEs: ROUND of them rounds half to even (ROUND(ST_X(POINT(2.5, 2))) is 2), and JSON writes whole ones as 1.0.
- BIT_AND, BIT_OR and BIT_XOR of a binary string (a BINARY/VARBINARY column, CAST AS BINARY) work byte by byte as in MySQL 8.4: grouped, ungrouped and as windows, a string of the argument's length over no rows (all ones for BIT_AND), 3513 for values of different lengths and 3514 for arguments longer than 511 bytes (BLOB columns). They read such values as numbers (0, with warnings).
- AVG of a DECIMAL expression whose declared scale passes 30 (a
  DECIMAL(65,30) column times 1.43) divides at scale 30, as MySQL types
  the product; its quotient stopped at the sum's own digits
  (`-4658.216837484055372193333000000000` for MySQL's
  `-4658.216837484055372193333333333333`).
- IF, CASE and ELT whose result branches mix a string column or literal
  with numbers have MySQL's type, a VARCHAR of the longest branch written
  as text (`IF(c, name, id)` of a VARCHAR(20) and an INT is VARCHAR(20),
  of a CHAR(4) and an INT VARCHAR(11)), in CREATE TABLE ... AS SELECT
  and result metadata; they were TEXT.
- WITH ROLLUP subtotals meet their rows in MySQL's order when an index
  covers part of the GROUP BY list (`GROUP BY g, b WITH ROLLUP` over
  `KEY (g)`: the sort reads the rolled-up columns too, so the levels no
  longer fell back to key order, which changed GROUP_CONCAT's order and
  VARIANCE/SUM's last digits), when the WHERE is an equality on an
  index's first column (the rows come in that index's order, as MySQL's
  ref access reads them; JSON_ARRAYAGG too) and for an expression key
  (`GROUP BY g % 2`); and a rollup row takes its non-aggregate items
  from the last group below it, as MySQL builds it: the spelling of a
  case-insensitive group (`'A'` after `'a'` rows), ANY_VALUE and plain
  columns.
- SUBSTRING_INDEX, QUOTE, ELT, INSERT, REPEAT, REGEXP_REPLACE,
  REGEXP_SUBSTR, MAKE_SET and EXPORT_SET of a column keep the column's
  collation, as MySQL derives it: `SUBSTRING_INDEX(name, ',', 1) = 'AB'`
  over a case-insensitive column was false (compared byte-wise), and
  their GROUP BY, DISTINCT and CREATE TABLE ... AS SELECT columns took
  the connection's collation. String functions of a JSON column (UPPER,
  SUBSTR, TRIM, HEX, QUOTE, ...) are LONGTEXT in CREATE TABLE ... AS
  SELECT, as CONCAT of one already was (they were TEXT).
- String results over numbers have MySQL's lengths: REPEAT of a number
  or temporal column counts its text (REPEAT(int_col, 2) is VARCHAR(22),
  it was LONGTEXT), IFNULL/COALESCE of a string and a number are a
  VARCHAR of the longer (IFNULL(char5_col, 0) is VARCHAR(5), it was
  TEXT), and an integer literal counts its sign (CONCAT(5) is VARCHAR(2),
  CONCAT(c, 123) of a CHAR(5) VARCHAR(9); a folded -5 or -12.5 as long as
  its text).
- A JSON column read as a number follows MySQL's JSON rules in
  arithmetic, numeric functions, CAST to a number and SUM/AVG: `true` is
  1, a JSON string its number (`"5"` is 5, `"5x"` 5), and null, arrays,
  objects and other strings 0 with warning 3156 "Invalid JSON value for
  CAST to DOUBLE from column j at row n" (DECIMAL for DIV and CAST AS
  DECIMAL, INTEGER for CAST AS SIGNED), the error of a strict data
  change. The column's text was read as a string: `j + 1` of `true` was
  1 and an UPDATE adding it failed with 1292. ENUM and SET columns are
  refused as JSON documents (3146: JSON_TYPE(e), JSON_LENGTH(st)), while
  JSON_QUOTE, JSON_UNQUOTE and JSON_ARRAY still take them as strings.
- Arithmetic (also `%`) and SUM/AVG over BINARY/VARBINARY, BLOB, ENUM,
  SET and JSON columns are DOUBLE in result metadata and CREATE TABLE
  ... AS SELECT, as are CEIL/FLOOR of DATE/DATETIME/TIMESTAMP/TIME
  columns and ROUND/TRUNCATE of those without fractional digits (they
  were BIGINT); SUM/AVG of a TEXT or BLOB column, and of a short
  VARCHAR/VARBINARY value MySQL's length check misses, read it without a
  1292 warning, so CREATE TABLE ... AS SELECT SUM(text_col) no longer
  fails. IF/CASE/COALESCE/IFNULL over integer columns keep the widest
  integer type (INT, not BIGINT), over FLOAT columns FLOAT (printed with
  six digits: 1.1, not 1.100000023841858), over JSON columns JSON and
  over YEAR columns YEAR, over CHAR(n) columns VARCHAR(n), over
  BINARY/VARBINARY(n) VARBINARY(n), over TEXT types LONGTEXT and over
  BLOB types LONGBLOB (they were TEXT), and NULLIF of a DATE/DATETIME/
  TIME column is a VARCHAR of its text's length, as MySQL's metadata and
  CREATE TABLE ... AS SELECT give them; arithmetic over such an IF reads
  a TEXT/BLOB column quietly, as the column itself is read.

## [0.13.0] - 2026-12-26

### Changed

- **Breaking (MySQL 8.4 parity, `#20`):** The MySQL protocol handshake,
  `@@default_authentication_plugin`, `SHOW CREATE USER`, and
  `cobaltdb-server -mysql-auth-plugin` now default to
  `caching_sha2_password` instead of `mysql_native_password`. Existing
  clients that authenticate with `mysql_native_password` continue to be
  accepted, and servers can opt back into the legacy default via
  `-mysql-auth-plugin=mysql_native_password`.
- **MySQL 8.4 parity (`#14`):** Standalone `CREATE DATABASE` (when new or
  not `IF NOT EXISTS` on an existing name) and `ALTER DATABASE` now report
  `1` affected row (matching MySQL 8.4 and `-multi-database` mode), and
  `-default-collation` help text reflects the `utf8mb4_0900_ai_ci` default.

### Fixed

- GREATEST/LEAST of integers count as integers for AVG and SUM:
  AVG(GREATEST(3, 0)) is the DECIMAL 3.0000 and SUM(LEAST(n, 2)) a
  DECIMAL, as in MySQL (they were a DOUBLE 3 and a BIGINT).
- TIME, SEC_TO_TIME, MAKETIME, TIMEDIFF and ADDTIME take their argument's
  fractional digits as MySQL does: a whole DECIMAL column value keeps the
  column's scale (SEC_TO_TIME(d) of 1.00 is 00:00:01.00, it was
  00:00:01), and the static types prepare probes and empty CTAS use count
  a DOUBLE argument's six digits and a DECIMAL's scale (TIMEDIFF(f, 1) is
  TIME(6), SEC_TO_TIME(1.5) TIME(1); they were TIME).
- CREATE TABLE ... AS SELECT is a data change: in a strict session a
  conversion strict mode refuses (1/0, CAST('x' AS SIGNED), a date
  function's unreadable argument, LOG(0)) fails it with MySQL's error and
  creates no table; it stored NULL or 0.
- Date arithmetic whose date operand is not temporal (DATE_ADD('2024-01-01',
  INTERVAL 1 DAY), d + INTERVAL of a VARCHAR column, ADDDATE/TIMESTAMPADD/
  ADDTIME/SUBTIME of strings and numbers) is typed as MySQL's string:
  CHAR(29) on the wire, VARCHAR(29) in CREATE TABLE ... AS SELECT and
  view columns (it was DATE/DATETIME/TIME from the values, or TEXT).
- A view's WITH CHECK OPTION reads the value an UPDATE or ON DUPLICATE
  KEY UPDATE stores: SET a = 2.5 of an INT column stores 3, which fails
  a < 3 with 1369 (it was checked as 2.5 and the row left the view);
  computed values of integer columns are read rounded.
- ON DUPLICATE KEY UPDATE through a view WITH CHECK OPTION treats an
  update that changes a character column's bytes as a change ('a' to 'A'
  under a case-insensitive collation): the updated row is checked and a
  row the view hides fails with 1369, as MySQL compares records (the
  update was applied unchecked).
- Spatial columns and expressions (POINT, GEOMETRY, ST_GeomFromText,
  ST_Buffer, IFNULL of geometries, ...) are sent as MySQL's GEOMETRY type
  (0xff), binary, instead of BLOB; table columns keep the BLOB flag and
  expressions carry BINARY only, as MySQL 8.4 sends them.
- Expressions over NULL get MySQL 8.4's types: a choice among NULL values
  only (IFNULL(NULL, NULL), COALESCE(NULL), IF/CASE of NULLs, MIN/MAX/
  ANY_VALUE(NULL), NULLIF(NULL, x)) is a NULL column, arithmetic, unary
  minus, ABS/CEIL/FLOOR/ROUND/TRUNCATE/MOD/SUM/AVG of NULL are DOUBLE,
  NULL DIV n, UNIX_TIMESTAMP(NULL) and LAST_INSERT_ID(NULL) BIGINT, and
  CAST(NULL AS YEAR | BINARY) YEAR / VARBINARY(0) (all went out as
  VARCHAR).
- JSON_STORAGE_SIZE and JSON_STORAGE_FREE are sent as BIGINT also when
  their value is NULL (they went out as VARCHAR).
- An ALTER TABLE renaming a column that a CHECK it keeps reads (RENAME
  COLUMN, or CHANGE to another name) fails with 3959 before its other
  actions' errors (a MODIFY of the old name's 1054, a missing index's
  1091, a taken name's 1060), as MySQL 8.4 reports it.
- An ALTER TABLE adding a foreign key over a column the table will not
  have is 1072, found with the other keys' columns before a CHECK of the
  same statement naming the column (1054), as MySQL 8.4 reports it; and
  one referencing a missing table is 1824 before a MODIFY of the same
  statement copies a row it cannot convert (1366).
- ALTER TABLE and DROP INDEX ... ON a name that is no base table fail as
  MySQL 8.4's do before looking at their actions: 1146 for a missing table
  (DROP INDEX gave 1091, RENAME INDEX 1176) and 1347 for a view; DROP
  INDEX ... ON a temporary table found no index (the statement was not
  bound to the session's temporary table).
- MIN/MAX of an ENUM or SET column keep the ENUM/SET flag only when
  grouped: an ungrouped one is a CHAR(n) and ANY_VALUE a VARCHAR(n), as
  MySQL 8.4 sends them.
- A grouped MIN/MAX of an ENUM or SET column next to GROUP_CONCAT,
  JSON_ARRAYAGG or a DISTINCT aggregate (MySQL groups those by a sort) is
  a CHAR(n) without the ENUM/SET flag, and NULLIF(x, y) has x's integer
  type also when it is NULL (NULLIF(a = b, 0) went out as VARCHAR).
- A window SUM/AVG of a constant DECIMAL expression adds its whole
  value, as MySQL does (it stores only arguments that read columns in its
  window table at their scale): SUM(CAST(1/3 AS DECIMAL(30,12)) / 7) OVER ()
  lost its last digits.
- String results are sized as MySQL 8.4 sizes them: counts given by
  constant calls are read (SPACE(HEX(1)) is VARCHAR(1), SPACE(NULL) and
  CONVERT(SPACE(NULL) USING utf8mb4) VARCHAR(0), REPEAT(s, -1) LONGTEXT),
  SUBSTR/MID/LEFT follow MySQL's start rules and read binary functions'
  bytes (MID(INET6_ATON(a), 1, 2) is VARBINARY(2), not LONGBLOB), a binary
  CONCAT/CONCAT_WS/IFNULL/COALESCE/GREATEST/LEAST counts a character
  argument at four bytes a character (CONCAT(vb, 'x') of a VARBINARY(4) is
  VARBINARY(8)), GREATEST/LEAST of strings are strings, CAST AS BINARY
  and _binary literals count their bytes (UPPER(CAST('Straße' AS BINARY))
  is VARBINARY(24), not LONGBLOB) and NULLIF of strings has its first
  argument's type.
- ROUND/TRUNCATE of an integer count BIGINT's digits in DECIMAL
  arithmetic, as MySQL 8.4 types them ((a - 3) + ROUND(3, 3) of a
  DECIMAL(32,12) column is DECIMAL(34,12); it was DECIMAL(65,12)).
- A number DEFAULT of a character column is stored as MySQL stores it:
  a decimal keeps its scale, a double is MySQL's text of it and a negative
  zero is '0.0' (VARCHAR DEFAULT 1.5e3 showed '1.5e3' in SHOW CREATE TABLE,
  and DEFAULT 1.50 stored '1.5').
- A value refused by a DATE, DATETIME or TIME column is shown in its
  1292 message as MySQL shows it, control characters and bytes that are no
  UTF-8 as \xHH (INSERT of b'101' into a DATE column put the raw byte into
  the message).
- A view's result columns carry MySQL 8.4's metadata: the view as their
  table and the NOT NULL and NO_DEFAULT_VALUE flags of the columns they
  read (SELECT * of a view alone names their base table, as MySQL's merged
  view does); they went out with no table and no flags.
- Window functions returning their argument's value (MIN, MAX, LAG,
  LEAD, FIRST_VALUE, LAST_VALUE, NTH_VALUE of a column) have MySQL 8.4's
  types also over no rows: they were VARCHAR in empty results and
  COM_STMT_PREPARE probes, so binary results sent their numbers as text,
  and MAX of a TIMESTAMP(3) or TIME(2) column was a DECIMAL; BIT_AND/OR/XOR
  OVER are BIGINT UNSIGNED NOT NULL.
- A select list holding a correlated scalar subquery that aggregates
  sends the outer query's plain columns as nullable, as MySQL 8.4 does,
  and EXISTS (...) is NOT NULL.
- WITH ROLLUP queries send MySQL 8.4's column metadata: columns reading a
  group column may be NULL (they were sent NOT NULL and then held NULL in
  the super-aggregate rows), name no table, and ENUM/SET group columns are
  CHAR (VARCHAR under ORDER BY) without the ENUM/SET flag.
- INSERT() returns a binary string unchanged when the position is past
  its bytes: a byte above 0x7F was counted twice, so
  INSERT(X'E2822C', 4, 3, 'z') appended 'z'.
- SHOW INDEX, SHOW CREATE TABLE/VIEW/TRIGGER/PROCEDURE/FUNCTION/EVENT/
  DATABASE, SHOW DATABASES, SHOW PLUGINS, SHOW GRANTS and SHOW
  [FULL] PROCESSLIST send MySQL 8.4's column types and NOT NULL flags
  (Seq_in_index was a nullable BIGINT, MySQL's INT UNSIGNED NOT NULL;
  PROCESSLIST's Id and Time were text), and SHOW FULL COLUMNS, SHOW TABLE
  STATUS and SHOW VARIABLES/STATUS the ones MySQL's SHOW gives where they
  differ from information_schema's (Comment TEXT, Version INT,
  Variable_name NOT NULL).
- information_schema columns carry MySQL 8.4's result types and NOT NULL
  flags whatever the rows hold (an empty result sent every column as an
  untyped nullable VARCHAR, and integer columns were typed from their
  values: SEQ_IN_INDEX is an INT UNSIGNED NOT NULL, SQL_PATH MySQL's NULL
  type), and SCHEMATA, TRIGGERS, INNODB_TRX and FILES list MySQL's columns
  (DEFAULT_ENCRYPTION, ACTION_REFERENCE_OLD_ROW/NEW_ROW, lower-case trx_
  names, all 38 FILES columns).
- GROUP_CONCAT is typed by group_concat_max_len as MySQL 8.4 types it:
  VARCHAR(n) up to 512 characters, else a LONG_BLOB on the wire (it was
  always a VAR_STRING) and a text or mediumtext CREATE TABLE ... AS SELECT
  column; binary (VARBINARY, BLOB) when its value is.
- String functions with a constant count are sized as MySQL 8.4 reads
  the count (SPACE(2.5) and SPACE('3x') are VARCHAR(3), SPACE(-1) and
  LEFT(s, -1) VARCHAR(0), REPEAT('ab', '2') VARCHAR(4); they were
  LONGTEXT), and LEFT/RIGHT with a column count keep the string's length
  (RIGHT(s, n) of a VARCHAR(5) was TEXT).
- A derived table's columns keep the NOT NULL flag of what they read in
  result metadata, as MySQL 8.4's merged derived table does (SELECT x.*
  FROM (SELECT id FROM t) x sent id nullable, and a star over a derived
  table beside other items lost every flag), and CREATE TABLE ... AS
  SELECT makes such a column NOT NULL without an implicit DEFAULT 0.
- A REPLACE with an explicit AUTO_INCREMENT key on a table with BEFORE
  INSERT triggers keeps the counter raise when deleting the conflicting
  row fails (a BEFORE DELETE trigger's SIGNAL), as InnoDB does: the next
  generated id followed the old counter.
- DECIMAL precisions follow MySQL 8.4 for decimal literals and FLOOR/CEIL:
  a written integer zero is a digit (0.5 is DECIMAL(2,1), .5
  DECIMAL(1,1); 0.5 * 0.5 was DECIMAL(2,2) and is DECIMAL(4,2)), and
  FLOOR/CEIL returning a BIGINT count BIGINT's digits (c - CEIL(0.5) is
  DECIMAL(23,2) for a DECIMAL(10,2) c, not DECIMAL(11,2)).
- Binary strings made of literals are typed as MySQL 8.4 types them:
  `_binary 'Ab'` is VARBINARY (it was VARCHAR), a string function of a
  hex literal is VARBINARY of its bytes (UPPER(X'E282') was LONGBLOB),
  SOUNDEX of a binary string is binary, and FROM_BASE64 of a number or of
  INET6_ATON is sized from it.
- More results are typed as MySQL 8.4 types them, also from no rows (the
  COM_STMT_PREPARE probe): ANY_VALUE(col) keeps the column's type and NOT
  NULL (a BIGINT when MySQL groups through a temporary table), it was
  VARCHAR; UNIX_TIMESTAMP, PERIOD_ADD, PERIOD_DIFF and FROM_DAYS of NOT
  NULL arguments are NOT NULL; UNIX_TIMESTAMP of an integer or YEAR column
  is a BIGINT; and IFNULL/COALESCE of integer columns take their
  aggregated type, NULL arguments aside (COALESCE(n, NULL) is INT,
  IFNULL(tinyint, smallint unsigned) MEDIUMINT).
- EXTRACT(YEAR FROM d) is a signed int, as in MySQL 8.4: it was read as
  the unsigned YEAR(d), so EXTRACT(YEAR FROM d) - 3000 failed with 1690
  (MySQL: -976) and CREATE TABLE ... SELECT made it a YEAR column. View
  and CHECK texts write extract(unit from x) as MySQL does. A SELECT kept
  in a temporary table (DISTINCT, GROUP BY through one, window functions)
  sends small integer functions as INT (DISTINCT MONTH(d)), as MySQL
  stores them.
- TIMESTAMP(d, t) reads its time as ADDTIME does: a date-time is NULL
  (it was added as a time), a time before junk counts with warning 1292,
  and a number's decimals are digits of the result (TIMESTAMP(d, 5.5) is
  '... 00:00:05.5'); CREATE TABLE ... SELECT makes it a DATETIME of the
  wider argument's digits (six for a string column), not TEXT.
- DECIMAL results built on integer functions take MySQL 8.4's digits for
  the function: AVG(MONTH(d)) is DECIMAL(6,4) and SUM(LENGTH(s))
  DECIMAL(31,0) (both were DECIMAL(65,...)), and truth values count one
  digit (AVG(s LIKE 'a%') is DECIMAL(5,4)). TIME_TO_SEC is an int, and
  MIN/MAX/ANY_VALUE of an integer divide as a DECIMAL: MAX(n) / 2 is
  1.5000, not 1.5.
- A YEAR(x) select item is sent as MySQL 8.4 sends it: a YEAR without
  ZEROFILL when no temporary table holds the rows (Connector/J reads
  YEAR as a date), an INT UNSIGNED with DISTINCT, a GROUP BY through a
  temporary table or a window function; it was always a BIGINT
  UNSIGNED, which MySQL sends only next to aggregates without GROUP BY.
- String functions with binary arguments are binary as MySQL 8.4
  decides it: LPAD, RPAD, REPLACE, INSERT, SUBSTRING_INDEX and TRIM by
  the string they change (LPAD(name, 4, varbinary_col) is VARCHAR, TRIM(x
  FROM varbinary_col) VARBINARY), ELT/MAKE_SET/EXPORT_SET by their
  strings, and a function of only NULL arguments is VARBINARY (CONCAT(NULL),
  UPPER(NULL), also nested), so drivers read text or bytes as MySQL's
  metadata says.
- String functions are sized by MySQL 8.4's length rules in result
  metadata and CREATE TABLE ... AS SELECT (they were TEXT): QUOTE 2n+2,
  REPEAT n*k, SPACE k, INSERT n+m, ELT, MAKE_SET, EXPORT_SET, SOUNDEX,
  SUBSTRING_INDEX, REGEXP_SUBSTR, HEX (16 of a number), TO_BASE64, MD5,
  SHA1, SHA2, BIN/OCT/CONV, FORMAT, DAYNAME/MONTHNAME, INET_NTOA,
  INET6_NTOA, BIN_TO_UUID, GET_FORMAT and DATE_FORMAT/TIME_FORMAT (from
  the format: %M/%W 64, %a/%b 32, %H/%k 7; ten per character of a
  format known per row); lengths known only per row
  (SPACE(n), REPEAT(s, n), LPAD(s, n, ...), REGEXP_REPLACE) are
  LONGTEXT, as MySQL types them.
- Results read from no rows (COM_STMT_PREPARE probes, empty tables,
  CREATE TABLE ... AS SELECT) take MySQL 8.4's types: RAND() and CAST(x
  AS DOUBLE/REAL) are DOUBLE (were VARCHAR), IS_IPV4/IS_IPV6/
  IS_IPV4_COMPAT/IS_IPV4_MAPPED/IS_UUID integers, NULLIF/IF/COALESCE of
  VARCHAR columns the column's VARCHAR(n) (NULLIF of a character column
  was DOUBLE); and FIELD, INTERVAL, the IS_IPV4 family, LIKE, IN lists,
  REGEXP, LOCATE/INSTR/POSITION, FIND_IN_SET, STRCMP, ORD, CRC32,
  BIT_COUNT, REGEXP_INSTR/LIKE, MAKE_SET and number casts of NOT NULL
  operands are NOT NULL, as MySQL declares them.
- A GROUP BY that MySQL 8.4 groups in a temporary table (no index read
  of the GROUP BY columns, no DISTINCT aggregate, GROUP_CONCAT or WITH
  ROLLUP; grouped joins and derived tables too) adds each SUM/AVG argument rounded to its
  DECIMAL scale, capped at 30, as that table's field stores it:
  AVG(h / 70000) by group is 0.0000715000 where each quotient's digits
  past the sixth were summed (0.0000714280). Ungrouped aggregates and
  index reads keep the unrounded values, as in MySQL.
- UNHEX and FROM_BASE64 results are sized from their argument's bytes as
  MySQL 8.4 sizes them (a character string's characters count four
  bytes; FROM_BASE64 is three quarters of it, rounded down): UNHEX of a
  VARCHAR(10) is VARBINARY(20), not VARBINARY(5). A predicate inside a
  string function is one character long (CONCAT(a = b) is VARCHAR(1),
  was TEXT in CREATE TABLE ... AS SELECT).
- CREATE TABLE ... AS SELECT gives JSON functions' text MySQL 8.4's
  column types and collations: JSON_QUOTE(x) is VARCHAR(6n + 2),
  JSON_TYPE VARCHAR(17) and JSON_VALUE without RETURNING VARCHAR(512)
  (all were `text`), JSON_VALUE's text is utf8mb4_0900_bin and JSON
  text (`->>`, JSON_UNQUOTE, JSON_QUOTE, JSON_PRETTY, CONCAT(j, ...))
  utf8mb4_bin, also for derived-table columns.

## [0.12.0] - 2026-12-26

### Changed

- **Breaking (MySQL 8.4 parity, `#13`):** `DefaultCollation` is now
  `utf8mb4_0900_ai_ci` instead of `utf8mb4_bin`. Explicit `COLLATE` clauses,
  persisted table collations, explicit `binary` / `SET NAMES binary`
  collations, and case-sensitive `information_schema` identifier columns
  (`TABLE_NAME`, `TABLE_SCHEMA`, etc.) remain byte-wise (`utf8mb4_bin`).

### Fixed

- Restored the MySQL 8.4 `6125` (`HY000`) unique-parent foreign key check
  in `pkg/catalog/catalog_ddl.go` and `pkg/protocol/mysql_errors.go` (`#32`).
- A JSON extraction (j->'$.k', JSON_EXTRACT) of a string written to a JSON
  column stores that string, as MySQL 8.4 does: INSERT ... VALUES and
  INSERT ... SELECT (also through a scalar subquery, a derived table or a
  UNION), UPDATE ... SET q = q->'$.k' and CREATE TABLE ... AS SELECT failed
  with 3140 "Invalid JSON text", since the string's bare text was parsed
  as JSON; an extracted double such as 2.0 stays a DOUBLE (INSERT ...
  SELECT stored the integer 2).
- COLLATION() of JSON_UNQUOTE and `->>` results is utf8mb4_bin and of
  JSON_VALUE utf8mb4_0900_bin, as in MySQL 8.4 (they reported the
  connection's collation).
- Strings read from a JSON value are LONGTEXT in result metadata and CREATE
  TABLE ... AS SELECT, as MySQL 8.4 types them: JSON_UNQUOTE(j),
  j->>'$.k', CAST(j AS CHAR), CONCAT(j, 'x'), JSON_PRETTY and functions of
  them (they were VARCHAR, and CTAS made `text` of j->>'$.k'); expression
  results that long go out as MySQL's LONG_BLOB/MEDIUM_BLOB types while
  table columns stay BLOB. 1 MEMBER OF (j) and JSON_OVERLAPS of NOT NULL
  arguments are NOT NULL, and text that is no JSON read through `->`,
  `->>` or JSON_UNQUOTE(JSON_EXTRACT()) fails with MySQL's 3141 instead of
  error 1105 with Go's decoder text.
- JSON_VALUE without RETURNING returns the scalar's JSON text, a VARCHAR,
  as MySQL 8.4 does: JSON_VALUE('{"a": 1e2}', '$.a') is '100.0' (it was
  the integer 100), 2.0 stays '2.0', integers past BIGINT stay exact and
  a JSON-typed document's DECIMAL keeps its scale (JSON_OBJECT('a', 1.50)
  gives '1.50'). With RETURNING SIGNED/UNSIGNED a JSON string that is no
  integer ("1.5", "1e1") is a conversion error (NULL ON ERROR) instead of
  its leading digits, while a JSON number still rounds.
- SHOW CREATE TABLE and information_schema.COLUMNS show a literal
  DEFAULT as the column stores it, as MySQL 8.4: hex and bit literals by
  the column's type (INT DEFAULT 0x41 is '65', CHAR 'A', YEAR '2065'; it
  was written `DEFAULT (X'41')`, an expression default once reloaded),
  YEAR DEFAULT 0 as '0000' (it showed '2000'), DATE DEFAULT 101 as
  '2000-01-01', TIME DEFAULT TRUE as '00:00:01', BIT defaults as b'..',
  BINARY/VARBINARY ones in hex (COLUMN_DEFAULT), FLOAT ones at six digits
  and quoted numbers with spaces at the column's scale. TRUE/FALSE as a
  DATE/DATETIME/TIMESTAMP, ENUM or SET default and a numeric string as a
  SET default are refused (1067).
- CREATE/ALTER TABLE refuse a zero-date DEFAULT (1067 under
  NO_ZERO_DATE) only for DATE/DATETIME/TIMESTAMP columns: TIME DEFAULT
  '10:00:00' (read as the date 2010-00-00) and VARCHAR DEFAULT
  '0000-00-00' were refused.
- ALTER TABLE renames may take names other renames of the statement free
  (`CHANGE d a INT, CHANGE a x INT`, `RENAME COLUMN b TO c, RENAME COLUMN
  c TO b`), as in MySQL; they failed with 1060.
- ALTER TABLE reports a missing CHECK of DROP/ALTER CHECK (3821) before
  anything else, an AFTER naming a column the new column list lacks
  (renamed, dropped, added later or the column itself, 1054) with the
  MODIFY/CHANGE errors in statement order, ALTER/RENAME COLUMN's 1054
  after them, and DROP FOREIGN KEY's 1091 among the other drops in
  statement order, as MySQL 8.4; single-action statements too.
- SUM of DECIMAL values with more decimals than a float64 carries
  (products of DECIMAL(65,30) columns) is exact on every path, as MySQL's
  (-0.00000771000256999743, not ...97431): the SUM paths now know the
  argument's DECIMAL scale, as AVG's did.
- ALTER TABLE ... MODIFY c ... UNIQUE over repeated values fails with
  MySQL's 1062 naming the key the column's UNIQUE becomes (`b_3`); it was
  an unmapped 1105.
- ALTER TABLE reports its definition errors in MySQL's order before it
  copies any row: the column actions' 1054, then 1091 for DROP COLUMN
  and DROP INDEX in statement order, 1176, a repeated column name (1060)
  and each added key's 1061 or 1072; a MODIFY's conversion error (1366)
  came first. A single RENAME INDEX of a missing key is 1176 before its
  new name's 1061.
- `BINARY x` of a number is the binary string of its text, as CAST(x AS
  BINARY) and MySQL give it (`HEX(BINARY 5)` is 35, a VARBINARY column).
- A binary literal or constant binary function compared with, NULLIF'd
  or concatenated to text whose collation wins (a character or ENUM
  column, CAST AS CHAR) fails with 3854 when its bytes are no UTF-8, as
  MySQL converts it to the text's character set.
- FLOOR/CEIL of a DECIMAL with more than 18 digits (its integer digits,
  one more with a fraction) is a DECIMAL(n,0) on the wire, as in MySQL
  (`CEIL(a)` of a DECIMAL(32,12) is DECIMAL(21,0)); it was a BIGINT.
- The negation of text (`-CONCAT(d)`, `-s` of a character column) is a
  DOUBLE, as in MySQL: window and grouped AVG/SUM of it added DECIMALs.
- An ALTER TABLE whose RENAME INDEX or ALTER INDEX names a key the table
  lacks, drops or renames in the same statement fails with 1176 before
  it copies rows (1366) or names its added keys (1061), as MySQL does;
  ALTER INDEX of a key renamed in the statement, by either name, was
  accepted.
- ALTER TABLE ... ADD CHECK validates the stored rows against the
  declared checks only: an ENUM's error value '' no longer fails it with
  1265, as MySQL keeps the value.
- ALTER TABLE ... MODIFY of an ENUM or SET column to YEAR converts each
  value's position or bit mask ('a' is 2001), as MySQL does; it failed
  with 1366.
- A CREATE TABLE with a second primary key reports 1068 when MySQL's key
  checks reach it in definition order: a duplicate key name (1061) or a
  bad prefix (1089) of an earlier key comes first, and 1068 comes before
  the AUTO_INCREMENT key check (1075).
- ALTER TABLE ... MODIFY of a primary key column to TEXT/BLOB or JSON
  with NULL reports the key's 1170/3152 before 1171, as MySQL does.
- A non-strict write of text to a TIME column keeps the fraction of the
  time it starts with ('1.5x' is 00:00:01.5, '12:30.5x' 12:30:00.5),
  rounded to the column's digits, and stores 00:00:00 when an exponent
  follows the time's digits ('12e5x'), as MySQL does; '1.e1' is no
  exponent number (1292 when strict).
- ABS, ROUND and TRUNCATE of an integer count as integer operands in
  DECIMAL result scales: `ABS(3) + d` is sent with d's scale
  (8.370000...), as MySQL does; so does COALESCE(NULL, 3).
- Window SUM/AVG of a DECIMAL expression add each value at the
  expression's scale, as MySQL's window buffer stores it
  (`AVG(0.1 / b) OVER ()`).
- A DOUBLE divided by an exact DECIMAL value (more than 15 significant
  digits) is a DOUBLE, as in MySQL: `1e0 / d` returned DECIMAL division's
  four digits (-0.0002 instead of -0.00021336449455441528).

## [0.11.0] - 2026-12-26

### Changed

- **Breaking (MySQL 8.4 parity, `#12`):** `INT` and `INTEGER` now enforce
  MySQL's 32-bit signed (`-2147483648..2147483647`) and unsigned
  (`0..4294967295`) ranges with MySQL's `1264` (`Out of range value for
  column '...'`) error. Use `BIGINT` for 64-bit integers.
- **Breaking (MySQL 8.4 parity, `#32`):** Foreign keys referencing a
  non-unique parent key are now rejected with error `6125` (`HY000`), and
  `@@restrict_fk_on_non_standard_key` reports `1`.

### Fixed

- In-memory databases opened with `InMemory: true` and a non-`:memory:`
  virtual path no longer write `auto.cnf` to disk.
- ALTER TABLE ... ADD COLUMN of a STORED generated column (a table
  copy) refuses the zero dates the table's other columns hold in a
  strict session (1292), as MySQL 8.4 does.
- A derived table, CTE or set operation reading a BIGINT/INT UNSIGNED
  column keeps it unsigned, so `u - 1` of 0 over it is 1690 as in MySQL
  (it returned -1); 1690 messages name a single-table statement's columns
  by their table (`db`.`t`.`c`), as MySQL does.
- A derived table or CTE whose columns repeat a name is 1060 and two
  derived tables of one alias are 1066, as in MySQL; a missing table
  inside a derived table is 1146 (was 1105).
- INSERT ... ON DUPLICATE KEY UPDATE through a WITH CHECK OPTION view
  reports a value the row's column refuses (1366) before the check
  option, as MySQL does.
- The 1411 warnings of UNHEX/INET functions carry code 1411 over the
  MySQL protocol (were 1366/1105).
- WITH ROLLUP subtotals and the grand total add their rows in the order
  MySQL groups them (sorted by the whole GROUP BY list, or in the key
  order of an index leading with it), so GROUP_CONCAT without ORDER BY
  and STD/VARIANCE/floating sums agree with MySQL at every level; a
  GROUP BY with JSON_ARRAYAGG or JSON_OBJECTAGG is sorted, never read
  through an index, as MySQL plans it.
- An enforced ALTER TABLE ADD CHECK or ALTER CHECK ... ENFORCED refuses
  the zero dates the rows hold in a strict session (1292), as MySQL's
  table copy does; MODIFY of a DATE/DATETIME/TIMESTAMP column to TIME
  keeps each value's time (zero dates included, was 1292), and columns
  one ALTER converts together are no longer refused by each other's
  conversion.
- ALTER TABLE MODIFY from an integer, DECIMAL or floating column to
  DATE/DATETIME/TIMESTAMP converts each value through its text, as
  MySQL's copy does: INT 121 is no date (0000-00-00, 1265), DECIMAL(10,2)
  12 is '12.00' in the error, a FLOAT its six digits.
- MAKETIME rounds a seconds argument with more than six fractional
  digits to microseconds after checking the whole seconds, carrying into
  the minute (MAKETIME(0, 0, 59.9999999) is 00:01:00.000000, was NULL),
  with MySQL's two warnings when the carry passes 838:59:59.
- UNHEX, INET_ATON, INET6_ATON, INET6_NTOA and INET_NTOA warn 1411 for
  an argument that is no value of their kind, naming it as MySQL prints
  it (an error in a strict data change); INET_NTOA rounds a fractional
  argument and reads text by its leading integer, and INET6_ATON no
  longer trims spaces.
- ALTER TABLE MODIFY of a DATE, DATETIME or TIME column to YEAR reads
  each value as its number, as MySQL's copy does: a date is out of range
  (1264 when strict, 0000 otherwise) instead of becoming its year.
- A REPLACE whose holder's BEFORE DELETE trigger refuses the delete uses
  up the row's AUTO_INCREMENT value, as InnoDB's insert attempt does (a
  generated value is taken, an explicit one raises the counter).
- A view's check option checks only the rows an UPDATE changes: with
  ORDER BY ... LIMIT the rows the limit picks, and in a multi-table
  UPDATE the joined row a changed row takes its values from (the first
  match), as MySQL does; every matched row or joined pair was checked,
  failing UPDATEs MySQL runs.
- Errors raised while evaluating a WHERE, a GROUP BY expression or an
  aggregate's argument reach MySQL clients with the expression's own
  message, as MySQL sends them, without the engine's wrapper ("failed to
  evaluate aggregate expression in table t: ...", "WHERE evaluation
  error: ...").
- A DECIMAL division whose divisor is ABS, IFNULL, COALESCE, GREATEST,
  LEAST, NULLIF, IF, CASE or a scalar subquery of a quotient divides by
  the value passed on, as MySQL does (1/ABS(1/3) divided by the shown
  0.3333 and gave 3.0003; it is 3.000000003000000003).
- A string literal or parameter that is not wholly a number, compared
  with a number, warns once per statement (it warned once per row), and
  the warning says DECIMAL next to a DECIMAL-typed column expression, as
  MySQL converts the constant before reading rows.
- A DOUBLE past BIGINT written to a BIT column saturates as in MySQL
  (1e20 into BIT(64) stores 0x7FFFFFFFFFFFFFFF; a narrower BIT is 1406,
  it was 1264).
- A DOUBLE written to a BINARY(n) or VARBINARY(n) column is MySQL's
  my_gcvt text in n characters, as for CHAR(n) (-2.5e0 into BINARY(3) was
  1406), and PI() expressions count as DOUBLEs when written to character
  columns (PI() into CHAR(6) is '3.1416'; it was 1406).
- A prepared statement parameter bound as a number or boolean written to
  a JSON column is refused with 3140, as MySQL types it by its binary
  protocol type (node mysql2 and go-sql-driver send numbers so); string
  parameters stay JSON text.
- A strict UPDATE whose WHERE reads a row's text as a number with junk
  fails with that 1292 before the row's too long new value (1406), as
  MySQL stops at the conversion.
- CREATE TABLE reports a bad key prefix length (1089) and a repeated key
  name (1061) for the first key giving one in definition order, the name
  first for a key giving both, as MySQL prepares its keys.
- WITH LOCAL CHECK OPTION and views without a check option under one
  follow MySQL: a LOCAL view checks only its own WHERE and a view without
  one checks the WHERE of views below it only under a CASCADED view
  (every view's WHERE was checked once any view had a check option), and
  a value the column refuses is reported before the check option fails.
- REPLACE through a view that would replace a row the view does not show
  fails with MySQL's 3059; a view's check option reads the value the column
  stores (2.5 into an INT is 3), and a multi-table UPDATE writing a WITH
  CHECK OPTION view checks the rows it changes (UPDATE IGNORE skips them).
- INSERT ... ON DUPLICATE KEY UPDATE through a WITH CHECK OPTION view
  checks the updated row too, VALUES() of a renamed view column reads its
  base column (it failed with "column not present"), and a multi-table
  UPDATE may write a view over inner joins (it was 1288). An update that
  changes nothing is not checked, and a value its column refuses is
  reported first, as in MySQL.
- ABS, ROUND, TRUNCATE and FLOOR of TRUE or a predicate are BIGINT, as in
  MySQL 8.4; ABS(TRUE) and ROUND(1 = 1) were DOUBLE.
- An ALTER TABLE that MySQL 8.4 runs by copying the table (a column type
  change) refuses zero dates stored in other columns under a strict
  session's NO_ZERO_DATE / NO_ZERO_IN_DATE (1292 naming the column and
  row), and without strict mode keeps them with warning 1264, a zero
  month or day becoming the zero date; it copied them silently.
- CREATE TABLE reports a bad key prefix length (1089) before a foreign
  key column type mismatch (3780), as MySQL 8.4 prepares keys first.
- The text '0' (a short digit string of zeros) written to an ENUM column
  stores the error value '' without an error, as MySQL 8.4 reads it as
  the index 0, and ALTER TABLE ... MODIFY of a number column holding 0 to
  ENUM does the same; both failed with 1265.
- An extracted JSON number (JSON_EXTRACT, ->) written to a CHAR, VARCHAR
  or TEXT column is its JSON text, as in MySQL 8.4: 1 was stored as '"1"'
  and 2.5 refused as too long for CHAR(4).
- A negative number written to a YEAR column is out of range (1264) as in
  MySQL 8.4 even when it rounds or truncates to zero (-0.3, -0.3e0); it
  stored the year 0000.
- ALTER TABLE ... MODIFY of a text column to DECIMAL words its
  conversions as MySQL 8.4's copy does: text without a leading number is
  1366 "Incorrect DECIMAL value: '0' for column '' at row -1", one with
  junk after a number 1292 "Truncated incorrect DECIMAL value" in strict
  mode and quiet otherwise.
- ADDTIME/SUBTIME of a string or number first argument, a string in
  MySQL 8.4, is a DOUBLE in arithmetic (9223372036854775807 * ADDTIME(0,
  100) is 9.223372036854776e20, not 1690) and keeps its own digits in
  JSON (JSON_ARRAY(ADDTIME('10:00:00', '1:00')) is ["11:00:00"]).
  18446744073709551615 DIV TRUE is the dividend (it was 1690).
- ABS, CEIL, FLOOR, ROUND and TRUNCATE of a hex literal, and its
  negation, are DOUBLEs as in MySQL 8.4, so ROUND(ROUND(0x41), -1) and
  ROUND(ABS(0x41), -1) round half to even (60, not 70).
- An out-of-range error (1690) of + - * / names the expression as MySQL
  8.4 does, columns by name ('(`a` + 1)'), qualified by database and table
  when the reference is qualified or comes from a join
  ('(`db`.`t1`.`a` + `db`.`t2`.`b`)'); it named the operand values
  ('(9223372036854775807 + 1)'). A literal past DOUBLE's range (1e400)
  is MySQL's 1367 "Illegal double '1e400' value found during parsing",
  not a syntax error.
- Inside a transaction, an UPDATE moving a row onto a unique value the
  transaction had freed (SET a = NULL or DELETE of its committed holder)
  and given to an inserted row that the same UPDATE moves on (ORDER BY)
  no longer fails with 1062: the value's holder is the inserted row, not
  the committed one.
- MySQL sessions return rows with equal ORDER BY keys in the order MySQL
  8.4's filesort leaves them for a single table scanned in primary key
  order (an INTEGER key or none, or a range of it) whose sort fits the
  sort buffer: std::sort up to 100 rows (after an nth_element pass under
  a LIMIT), a stable sort past that, and the bounded queue for a LIMIT
  under a third of the estimated rows; they came in table order. A
  sort-based GROUP BY (GROUP_CONCAT, JSON_ARRAYAGG, DISTINCT aggregates)
  meets each group's rows in that sort's order too, which decides a
  case-insensitive group's spelling and GROUP_CONCAT's order.
- A DOUBLE read as an integer past BIGINT follows MySQL 8.4: CAST(POW(10,
  20) AS SIGNED), LEFT(s, 1e20 + 0), CHAR(POW(10, 20)) and INTERVAL POW(10,
  20) DAY fail with 1690 naming the expression (they saturated or were
  ignored), a DOUBLE column saturates with warning 1292 (bit operators
  failed with 1690), and a FLOAT column or scalar subquery gives BIGINT's
  least value. -x of a constant BIGINT's least value is a DECIMAL, and a
  column's names the column in its 1690. DOUBLE overflow messages name the
  call as written ('exp(1e3)', not 'exp(1000)'), and COT(0) is 1690.
- DATE_ADD and interval arithmetic of a large SECOND, MINUTE, HOUR or
  MICROSECOND amount no longer overflow a time.Duration (INTERVAL
  10000000000 SECOND gave a date in 1756), and a result past a date's
  range is NULL with warning 1441.
- MySQL sessions sort grouped rows by ORDER BY as MySQL 8.4 does: groups
  enter the sort in key order when MySQL's plan sorts them, an ORDER BY of
  the leading GROUP BY columns sorts by all of them, and the sort leaves
  ties as filesort does (a LIMIT over a temporary table takes the bounded
  queue).
- GROUP BY with only MIN/MAX(DISTINCT ...) aggregates returns its groups
  in first-appearance order, as MySQL 8.4 aggregates them in a temporary
  table; they were sorted by key.
- Negating a BIGINT UNSIGNED value past BIGINT is exact for constants
  (-~1 is -18446744073709551614, it was -1.8446744073709552e19) and
  MySQL's 1690 for a column's value; ~x counts as an integer next to a
  DECIMAL (~1 * 2.0 was a BIGINT UNSIGNED 1690, ~1 + 0.5 lost its
  digits), and the 1690 of such values names the operands as written
  ('(~(0) + 1)').
- COALESCE/IF/CASE/LEAST branches that are all BIGINT UNSIGNED stay
  BIGINT UNSIGNED when the row's value is NULL (they were VARCHAR), a
  mix of signed and unsigned integers is MySQL's DECIMAL(21,0), and bit
  operators over NOT NULL operands are NOT NULL in CREATE TABLE ...
  SELECT; hex literal arithmetic (0x41 - 1) is BIGINT UNSIGNED.
- An IF or CASE choosing a hex literal is read as a DOUBLE in
  arithmetic (IF(1, 0x41, 2) - 100 is -35; it was 1690) and by its bytes
  in bytewise bit operators (IF(1, 0x41, 2) << 1 is 0x82).
- Bit operators and BIT_COUNT warn 1292 "Truncated incorrect INTEGER
  value" for text they read only the start of ('3x' | 0), an error in
  strict data changes.
- FIND_IN_SET keeps trailing spaces under PAD SPACE collations
  (FIND_IN_SET('b', 'a,B ') is 0, FIND_IN_SET(' ', ' ') 1), FIELD of text
  fails with 3854 for a binary argument that is no UTF-8, and a search
  function's number over a binary string (LOCATE('x', 0xE2)) is a binary
  string in string functions, so INSERT/REPLACE convert nothing.
- A DECIMAL bit operand is rounded half away from zero and clamped to
  BIGINT with warning 1292 (9223372036854775806.9 | 0 is
  9223372036854775807; it went through a double, 2^63), and a string
  function of a predicate (RIGHT(1 > 0, -1)) has the connection's
  collation.
- ELT and MAKE_SET evaluate only the strings their first argument picks
  (ELT(1, 'a', x) raises nothing for x), and a DECIMAL integer parameter
  (LEFT('abc', 1.6)) no longer warns 1292 about its rounded text.
- YEAR(d) results carry the UNSIGNED flag, MIN/MAX of an int expression
  are bigint in CREATE TABLE ... SELECT (MIN(MONTH(d)), MAX(CRC32(s))
  bigint unsigned), a signed branch next to CRC32(s) makes MySQL's
  DECIMAL(10,0), and a grouped MIN/MAX of a YEAR column is a YEAR
  ('0000' for the zero year).
- NULLIF of a hex literal is its number in arithmetic and bit operators
  (NULLIF(0x41, 'x') + 0 is 65), as MySQL reads NULLIF's first argument,
  also as a branch of IF or CASE.
- GREATEST/LEAST with a DOUBLE argument compare and return doubles
  (GREATEST(9223372036854775807, 1e3) is 9.223372036854776e18).
- CAST of a text to UNSIGNED warns 1105 for a negative leading integer
  ("Cast to unsigned converted negative integer to its positive
  complement"), to SIGNED for one past BIGINT, and both warn 1292 past
  64 bits; CAST(ADDTIME('10:00:00', 1) AS SIGNED) reads the string result
  (10), as MySQL's val_int does.
- A comparison is an integer operand of unsigned arithmetic ((0 << 0) -
  (1 >= 0) is MySQL's 1690, it was -1), and 1690 messages write
  comparisons and ISNULL(x) as MySQL prints them ((x is null)).
- MOD() of a string or DOUBLE argument and arithmetic over a string
  function (LEFT('77', 1) + 0) are DOUBLE, as % over a string literal
  was: JSON writes 1.0 and TIMEDIFF of one six fractional digits.
- ADDTIME/SUBTIME of a DATE or DATETIME zero date (a zero DATE column,
  FROM_DAYS(0)) are NULL, as in MySQL; the text was read as a time.
- MIN/MAX of YEAR(d) are sent as MySQL's YEAR type without ZEROFILL
  (BIGINT UNSIGNED in CREATE TABLE ... AS SELECT), and arithmetic over
  one is unsigned (MAX(YEAR(d)) + 0 is int unsigned).
- GREATEST/LEAST of TIME values are a TIME (GREATEST(a, b) + 0 is 100
  for '00:01:00', and TIME in result metadata and CREATE TABLE ... AS
  SELECT), and of DATE/DATETIME expressions their temporal type.
- CAST of NULLIF(0x41, ...) AS DOUBLE or DECIMAL is the hex literal's
  number (65), as for an IF choosing it.
- A DECIMAL pattern of LIKE (or ESCAPE) is its text with its scale, as
  the matched value already was: 1 LIKE 1.0000 is 0.
- TIME() of an IF or CASE choosing a DATE is midnight, as MySQL reads
  the chosen branch (it read '0005-07-17' as 00:00:05).
- An exact DECIMAL argument of a date function (a DECIMAL past 15
  digits' result, MOD with a BIGINT UNSIGNED) is a date number, as a
  shorter one was: YEAR of 1.0000 is NULL with warning 1292, not 2001.
- A date string whose leading digits end at a point is read in MySQL's
  internal format, fixed field widths with the point a delimiter:
  DATE('0.112') is 2000-11-02 and TIMESTAMP('20240105.5') 05:00:00
  (they were NULL and midnight with a fraction).
- CAST(x AS DATE | DATETIME) warns 1292 for a value that is no date
  ("Incorrect datetime value") or is read up to junk ("Truncated
  incorrect date value"), CAST(x AS TIME) "Truncated incorrect time
  value" for either, and a strict INSERT or UPDATE fails with it
  instead of storing NULL, as in MySQL.
- INTERVAL arithmetic on a TIME value keeps the larger of its and the
  interval's fractional digits (TIME(3) + INTERVAL 1.5 SECOND is
  '00:01:41.500', SEC_TO_TIME('100') + INTERVAL 1 DAY keeps six digits),
  and a time-shaped string operand is read as a date-time, NULL with
  warning 1292, as MySQL reads '10:00:00' + INTERVAL 1 HOUR.
- A grouped MAX(YEAR(d)) that MySQL groups through a temporary table (a
  GROUP BY no index serves, of an expression or of a join, or ordered by
  an aggregate) is sent as MySQL's BIGINT UNSIGNED, not YEAR.
- EXTRACT's time units (HOUR ... SECOND_MICROSECOND) read text as HOUR()
  does: a date alone by its leading number (EXTRACT(MINUTE FROM
  '2024-02-29') is 20), digits past TIME's range clipped (EXTRACT(HOUR
  FROM '20240105') is 838, it was NULL), a time before junk and a zero
  date's clock; TIME arguments past 838:59:59 lose their fraction
  (TIME('20240105.5') is 838:59:59.0) and warn 1292, and numbers below
  1e10 that are no TIME (HOUR(20240105.5), EXTRACT(HOUR FROM 20240105))
  are NULL with "Truncated incorrect time value", as in MySQL 8.4.
- NULLIF of an IF, CASE or NULLIF that chooses a hex literal is the
  literal's number in conditions, arithmetic and numeric casts
  (IF(NULLIF(IF(1, 0x41, 2), 12), 'y', 'n') is 'y'), as MySQL 8.4 reads
  it; only NULLIF of the literal itself was.
- MySQL protocol sessions refuse the argument types MySQL's JSON
  functions do not take: a number, boolean or date and time value as a
  JSON document is 3146 (JSON_LENGTH(1), JSON_CONTAINS('[1]', 1)),
  JSON_QUOTE of anything but a string and JSON_UNQUOTE of a number or
  date and time value are 3064, as MySQL 8.4 does; they were read as
  JSON text.
- An invalid JSON path array leg reports MySQL's 3143 position: a
  character where ']' belongs is counted ('$[1.5]' is position 4), a
  range's 'to' needs lower case and whitespace after it, and [M to N]
  with M > N is reported right after N.
- ALTER TABLE counts ALTER COLUMN SET/DROP DEFAULT and SET VISIBLE/
  INVISIBLE among the actions INSTANT takes, as MySQL 8.4 does: adding a
  VIRTUAL column next to them, column adds and a rename of a foreign key
  column no longer fails with 1846.
- TIMESTAMPADD reads a text amount as MySQL does: a DECIMAL for SECOND,
  else its leading integer, with warning 1292 for the rest
  (TIMESTAMPADD(MONTH, '2x', d) adds two months; it was NULL), and
  FORMAT rounds its decimals parameter (FORMAT(1234.5678, 1.5) is
  1,234.57) and reads text by its leading integer.
- MAKEDATE, MAKETIME (hour and minute), WEEK/YEARWEEK (mode) and
  EXPORT_SET (bits and count) read their integer parameters as MySQL's
  val_int does: rounded (MAKEDATE(2024.5, 1.5) is 2025-01-02), text by
  its leading integer with warning 1292 (MAKEDATE('2024x', 1)), and
  DOUBLEs past BIGINT saturated (MAKETIME(1e20, 0, 0) is 838:59:59 with
  MySQL's warning). WEEK keeps a mode's three low bits (WEEK(d, 8) is
  mode 0; it was NULL), and MAKEDATE past 9999-12-31 is NULL.
- GREATEST of strings that compare equal under a case-insensitive
  collation returns the last of them (GREATEST('abc', 'ABC') is 'ABC'),
  LEAST the first, as MySQL does; GREATEST returned the first.
- A TIME result clipped to 838:59:59 (ADDTIME, SUBTIME, TIMEDIFF,
  SEC_TO_TIME, MAKETIME) warns 1292 "Truncated incorrect time value" with
  the value computed, TIME_FORMAT warns for the argument it reads in part,
  and TIMEDIFF of two date strings reads them as times by their leading
  numbers (TIMEDIFF('2024-01-01', '2023-01-01') is 00:00:01; it was
  00:00:00), as MySQL 8.4 does.
- CREATE TABLE refuses with 1061 a foreign key whose generated index
  would take the name of a key defined after it (FOREIGN KEY (a) ...,
  KEY a (c)) or, named after its constraint, of any key, as MySQL does;
  the table was created with the index renamed.
- UNIX_TIMESTAMP of a DOUBLE or character value known only per row (a
  DOUBLE or VARCHAR column, SIN(x)) is a DECIMAL with six decimals.
- CONVERT(x USING cs) and CAST(x AS CHAR CHARACTER SET cs) have cs's
  default collation (CONVERT(s USING utf8mb4) = 'AB' compares under
  utf8mb4_0900_ai_ci, not the column's), turn the characters cs lacks
  into '?' (CONVERT('çğü' USING latin1) is 'ç?ü') and read a binary
  string's bytes in cs; views print them as MySQL does
  (convert(`t`.`s` using utf8mb4)).
- BINARY before a keyword-named function or CASE (BINARY RIGHT(s, 1),
  BINARY IF(...)) parses; it was a syntax error.
- REPLACE, SUBSTRING_INDEX, LPAD/RPAD, INSERT, TRIM and QUOTE fail with
  MySQL's 3854 when a binary argument next to text is not valid UTF-8,
  and ORD of a binary string is its first byte (ORD(0xC3A7) is 195).
- A _binary literal is a binary string in comparisons: 'ab' = _binary
  'Ab' is false under a case-insensitive connection collation, while a
  case-insensitive column still wins over a binary literal in LIKE.
- CAST(x AS CHAR) of bytes that are no UTF-8 (CAST(0xFF AS CHAR), a
  VARBINARY or BLOB column) is NULL in a strict session and the text
  before the bad byte otherwise, with MySQL's warning 1300 ("Invalid
  utf8mb4 character string: 'FF'"); the bytes were returned as they were.
- MIN/MAX of a BIGINT UNSIGNED or BIT column keep its type in arithmetic:
  MAX(u) + 0 past BIGINT stays exact instead of becoming a DOUBLE, and
  MIN(u) - 1 at 0 fails with 1690 naming min(`u`).
- BIT(64) values past BIGINT are sent as the column's bytes, not as
  decimal text.

## [0.10.0] - 2026-12-25

### Added

- Engine-level ROW-format binary log emission (`catalog.DecodeBinlogRow`,
  `engine.DB.SetBinlogWriter`, `engine.DB.FlushCommittedBinlogRows`): decodes
  committed row writes into `WRITE_ROWS_EVENTv2`, soft-delete tombstones
  (`Version.DeletedAt > 0`) into full pre-image `DELETE_ROWS_EVENTv2`, and
  pairs consecutive tombstone + write ops on the same `(tree, key)` into
  `UPDATE_ROWS_EVENTv2`.

### Fixed

- YEAR(d) is unsigned, as in MySQL 8.4: YEAR(d) - 2025 fails with 1690,
  and YEAR(d) + 0 is a BIGINT UNSIGNED.
- A string function of numbers (LOWER(ORD(s)), UPPER(LENGTH(s) + 1)) has
  the connection's collation, so a binary REGEXP pattern against it
  fails with MySQL's 3995, as LOWER(5) does.
- INSTR, LOCATE and POSITION convert a binary substring to the searched
  text's character set and search under its collation, as MySQL 8.4
  does: LOCATE(0x62, 'ABC') is 2 (it was 0). A binary string searched
  still compares bytes, and a substring that is not valid UTF-8 now fails
  with MySQL's 3854 "Cannot convert string ... from binary to utf8mb4".
- GREATEST and LEAST of numbers and a hex literal or string compare and
  return strings, as MySQL does. A DECIMAL keeps its scale
  (LEAST(1.50, 0x41) is '1.50'), and arithmetic on the result is a
  DOUBLE (1 % LEAST(0.1, 0x41) is 0.09999999999999995, it was a DECIMAL
  0.1).
- FORMAT reads a DATE, DATETIME or TIME argument as a DOUBLE and rounds
  it half to even, as MySQL does: FORMAT(TIME('10:00:00.5'), 0) is
  100,000 (it was 100,001).
- UNIX_TIMESTAMP of a number that names no date (1, 20241301, 1.5) is 0
  with MySQL's 1292 warning, which is the error of a strict data change.
  A date number with a fraction warns "Truncated incorrect date value".
  An IF, CASE or COALESCE argument gives the result its DECIMAL scale:
  UNIX_TIMESTAMP(COALESCE(TRUE, 1.0000)) is 0.0000.
- A text compared with a DATE or DATETIME function, date arithmetic or
  scalar or IN subquery is read as a date, as MySQL does: '2024-1-2' =
  DATE('2024-01-02'), = (SELECT d FROM t ...), = STR_TO_DATE(...) and IN
  (SELECT d ...) compared the texts. A text column joined with a DATE or
  DATETIME column matches its dates written another way ('2024-1-2',
  '20240102'), a DATE by the text's date only; such a subquery compared
  with a number, or in arithmetic, is its number.
- UPDATE IGNORE names each row in its warnings ("at row 3"); they all
  said row 1.
- A case-insensitive text column compared with a DATE, DATETIME or TIME
  value (a typed literal, CAST, temporal function or column) is read as
  a date again: the UCA fold of its punctuation made s = DATE
  '2024-01-02' and s BETWEEN two dates match no row.
- A case-insensitive text column compared with a number compares as a
  number again under the UCA collations: comparisons, BETWEEN, IN lists
  and IN subqueries read the folded text ('-2' = -2 was false, and a
  strict UPDATE failed with 1292 naming the fold), FIELD with a number
  argument compares as doubles, and INSTR, LOCATE, STRCMP and FIND_IN_SET
  read a number argument as its text (INSTR(s, 2) of '-2' was 4). Joins
  of such a column with a number column match by number too.
- Case-insensitive collations order punctuation as MySQL 8.4 does:
  utf8mb4_general_ci after the letters ('abc' < '_', as it weighs letters
  as capitals, also 'Æ' < '×'), the UCA collations (unicode_ci,
  unicode_520_ci, 0900_ai_ci, turkish_ci, 0900_as_ci) by MySQL's weights,
  before the digits and letters ('a_1' < 'a-1' < 'a1', '“Hello' <
  'apple'), with '…' = '...', '½' between '1' and '2', ignorable
  characters ignored and trailing no-break spaces padding; characters past
  the BMP are one value in general_ci and unicode_ci ('😀' = '😁'), and
  turkish_ci keeps 'ö' and 'ø' apart. ORDER BY, comparisons,
  GREATEST/LEAST, MIN/MAX, GROUP BY, UNIQUE and index ranges followed
  byte order; folded indexes are rebuilt on open.
- A hex literal an IF or CASE chooses is its number as the right operand
  of AND/OR, in IS [NOT] TRUE/FALSE, XOR and WHERE, as MySQL reads it
  (NULL OR IF(0, 'x', 0x41) is 1, IF(0, 'x', 0x41) IS TRUE 1); it was
  read as the string 'A', which is false.
- SHOW CREATE VIEW and VIEWS.VIEW_DEFINITION write GROUP_CONCAT as MySQL
  does: its expressions as a list, ORDER BY items with ASC or DESC and
  the separator (group_concat(`t`.`a`,`t`.`b` order by `t`.`a` ASC
  separator ',')); a separator was written as a second argument, which
  MySQL reads as an expression to concatenate.
- GREATEST/LEAST over a date read zero dates and dates with a zero
  month or day as values (LEAST(d, z) of a '0000-00-00' z is
  '0000-00-00'; it was d), and when an argument is no date they warn
  1292 and compare the arguments' texts, as MySQL does (LEAST(d, 5,
  20230101) is '20230101'); the argument was skipped.
- GROUP_CONCAT(a, b) concatenates a and b per row in MySQL sessions and
  with DISTINCT, as MySQL does (GROUP_CONCAT(h, '-') is 'a-,b-'); b was
  the separator ('a-b'), SQLite's meaning, which the embedded API keeps
  for the plain two-argument form.
- Views, triggers, stored procedures and functions, materialized views
  and events created in a MySQL session keep their meaning after a
  restart: their stored text is rewritten into the engine's dialect
  ("text" becomes 'text', || becomes OR, backslashes are escaped again
  under NO_BACKSLASH_ESCAPES), since it is parsed again without the
  session's sql_mode. A trigger or procedure with a double-quoted string
  failed with "column not found" after a restart, a view's 1 || 0 became
  '10', and an event body with a double-quoted string failed every run.
- A JSON value written to a YEAR column rounds a number half away from
  zero (JSON_EXTRACT('[2.5]', '$[0]') is 2003; it was truncated to
  2002) and refuses strings and booleans (1366), as MySQL does.
- A JSON extraction written to a BIT column stores its JSON text's
  bytes, as MySQL does (JSON_EXTRACT('[2]', '$[0]') is b'00110010', 2.5
  is 1406); it stored the number.
- + - * over a DATETIME, TIMESTAMP or TIME value written to a string
  column keeps MySQL's six fraction digits when the value has
  microseconds (DATETIME(3) + 0 stores '20240229123000.123000'; it
  stored the three digits a SELECT shows).
- Temporal column writes follow MySQL 8.4's readings: a number with a
  fraction whose whole part is a date number (20000103.5, 103.5) is 1292,
  or the date with warning 1265 when lenient (the fraction was kept as
  fractional seconds); digit text whose digits end before the seconds
  reads a '.' as the next part's delimiter ('20000103.5' is 05:00:00,
  '20000103.123' 12:03:00); a DATE column dropping a time and a TIME
  column dropping a date (new) note 1292 in strict writes and 1265 in
  lenient ones (it was 1292 always), numbers with fractions included;
  a TIME written to a DATE column is rounded to the second first
  (23:59:59.6 is the next day). CAST of a negative time below one second
  AS TIME keeps its sign (CAST('-00:00:00.6' AS TIME(1)) was 00:00:00.6).
- Bit operators read an IF or CASE operand through the branch it
  chooses, as MySQL 8.4's val_int does: IF(1, -0.75, 'x') << 0 is
  18446744073709551615 (the DECIMAL -0.75 read as -1); the IF's string
  '-0.75' read 0.
- CEIL/FLOOR of a DOUBLE or a string keep a negative zero, as MySQL 8.4
  prints it (CEIL(-0.75e0) and CEIL('-0.2') are -0); CEIL of a DECIMAL
  stays 0.
- MD5, SHA1 and SHA2 of LOCATE/INSTR/POSITION/FIELD/GREATEST/LEAST
  compare that call's strings byte-wise, as MySQL 8.4 gives it their
  binary collation: MD5(LOCATE('B', 'abc')) hashes '0' under a _ci
  collation; it hashed '2'.
- Text read as a number keeps a zero's sign, as MySQL's DOUBLE does:
  'a' * -1 and -1 * 'a' are -0, TRUNCATE('-00:00:04', -1) is -0; they
  were 0.
- A quotient written to a date column is named in its 1292 at its
  internal nine digits ('0.333333333', as MySQL 8.4 words it), and an
  INSERT ... SELECT names the value it read, not the zero date.
- A negative DECIMAL value that rounds to 0 (-0.3, -2.25 / 7) written to
  an UNSIGNED integer column is out of range (1264; 0 with that warning
  outside strict mode), as MySQL 8.4 stores decimals there; it stored 0.
- INSERT ... SELECT without FROM converts its values for the target
  columns as INSERT ... VALUES does (SELECT CURDATE() into an integer
  column is its number, SELECT 1/7 into a DATE names '0.142857142' in its
  1292); it refused the date with 1265.
- Arithmetic over a temporal function or an IF/CASE/COALESCE of temporal
  values takes its number's scale, as over a temporal column (CURDATE() /
  2 is the DECIMAL 10120612.0000, IF(1, CURDATE(), NOW()) * 1.5
  30361836.0, CAST(x AS DATE) / 2 scale 4), as in MySQL 8.4.
- Date texts MySQL 8.4's str_to_datetime reads are dates: leading digits
  followed by '.' are its fixed-width internal format ('1.2.3' is
  2001-02-03, '123.1.1' 2012-03-01 01:00:00, '1.0000' 2001-00-00), and
  a delimited date's year of one or three digits is read as written
  ('1-2-3' is 0001-02-03, '123/1/1' 0123-01-01), in functions and
  column writes; they were no dates.
- BIT_AND, BIT_OR and BIT_XOR results are NOT NULL, as in MySQL 8.4
  (column metadata, and CREATE TABLE ... AS SELECT's bigint unsigned NOT
  NULL DEFAULT '0').
- Date and time functions and CAST AS DATE/DATETIME/TIME read a NULLIF
  as its integer, as MySQL 8.4's Item_bool_func does
  (CAST(NULLIF('2024-02-29', '') AS DATE) is NULL with 1292, TIME(NULLIF(
  '10:30:00', 'a')) 00:00:10); CAST AS DECIMAL/DOUBLE reads an IF or
  CASE choosing a hex literal as its number (CAST(IF(1, 0x41, 'x') AS
  DOUBLE) is 65); and an IF, CASE, IFNULL or COALESCE with a hex branch,
  or a temporal branch next to another kind, is a DOUBLE in arithmetic
  and ROUND (IF(1, 2, 0x41) * 1.5 is 3, IF(1, 1, CURDATE()) /
  9223372036854775807 1.0842021724855044e-19).
- INET6_ATON, ST_AsBinary/ST_AsWKB and the functions returning a
  geometry are binary strings, as in MySQL 8.4 (CHARSET(POINT(1, 1)) is
  binary, a regular expression over one is 3995).
- DIV reads a number written as text exactly, as MySQL 8.4's DECIMAL
  division does ('1000000000000000001' DIV 7 is 142857142857142857, it
  went through a double), an integer literal past BIGINT is BIGINT
  UNSIGNED (9223372036854775808 DIV -1 is 1690), and DIV's 1690 names
  the expression ('(9223372036854775807 DIV 0.5)').
- A TIME text of days and hours alone reads as MySQL 8.4's str_to_time
  does: TIME('1 10') is 34:00:00 (it was 10 seconds), '2 3 4' 51:00:00,
  '0 900' 838:59:59, and a day number followed by fewer than two
  characters is the number itself (TIME('1 2') is 00:00:01; a column
  write refuses both junk forms with 1292). Functions read a text past
  TIME's range as 838:59:59, as MySQL clips it (TIME_TO_SEC('900:00:00')
  is 3020399, ADDTIME('900:00:00', '-100:00:00') 738:59:59).
- Bit operators, BIT_COUNT and HEX read a number past BIGINT as MySQL
  8.4's val_int does: a number literal or an exact DECIMAL is clamped to
  BIGINT (1e19 | 0 is 9223372036854775807, ~1e19 9223372036854775808),
  and a computed DOUBLE fails with 1690 ((1e19 + 0) >> 1, POW(2, 64) & 1,
  -1e19 | 0); they were read as BIGINT UNSIGNED values. HEX of a DOUBLE
  rounds half to even (HEX(2.5e0) is 2).
- A string function's result is a binary string by the arguments MySQL
  8.4 aggregates character sets over: ELT, MAKE_SET, EXPORT_SET,
  REPEAT, SOUNDEX, SUBSTRING_INDEX, INSERT and TRIM ... FROM of a binary
  string are binary (CHARSET(), byte-counting functions, LIKE, 3995 in
  regular expressions), while a binary pad, search or replacement
  argument no longer makes LPAD/RPAD/REPLACE/NULLIF binary
  (CHAR_LENGTH(LPAD('ß', 3, 0x62)) is 3).
- DATE_FORMAT of dates with zero parts formats them as MySQL 8.4's
  make_date_time does: %j, %D and the week specifiers of the zero date
  and of year 0 or January day-zero dates (DATE_FORMAT(0, '%j %U') is
  '000 613566757', '0000-05-00' gives week 18), %a/%W/%w unless month and
  year are both zero, %M/%b unless the month is, and a fractional date
  number keeps its microseconds (DATE_FORMAT(0.1, '%f') is 100000).
- YEAR, MONTH, DAY, QUARTER and DATE_FORMAT of the zero date given as
  text are NULL with warning 1292 while the session's sql_mode has
  NO_ZERO_DATE (MySQL 8.4's default), as in MySQL; DATE/DATETIME values
  and numbers holding it still give 0.
- FROM_DAYS reads its argument as MySQL 8.4's integer parameters: a
  DECIMAL rounds (FROM_DAYS(730000.6) is 1998-09-04) and a DATE, TIME or
  date-time value is its number (FROM_DAYS(TIME('10:29:59')) is
  0281-11-22, it read the text's leading 10). An IF/CASE whose other
  branch is a numeric function reads a temporal branch's number in
  arithmetic too (IF(c, ADDTIME(t, 1e3), MOD(5, '12x')) / 1 was 0).
- An UPDATE without ORDER BY checks UNIQUE index keys as MySQL 8.4
  writes its rows, one by one in scan order: a row fails on a key an
  earlier row of the statement took or a later row still holds, so the
  1062 names the first such row's value (a later row meeting a holder the
  statement does not update was reported first).
- REGEXP_REPLACE refuses a binary replacement next to a character
  subject or pattern, and the reverse, with MySQL 8.4's 3995, also when
  an argument is NULL (REGEXP_REPLACE('abc', 'b', 0x78) replaced), and
  regular expression functions of a NULL subject compile their pattern
  first, so NULL REGEXP '' is 3685 and NULL REGEXP '(' 3691 (were NULL).
- TIMEDIFF, MAKETIME and SEC_TO_TIME read a DECIMAL quotient at
  microseconds and cut the result to its digits, as MySQL 8.4 does:
  TIMEDIFF(2/3, 0) is 00:00:00.6666 and TIMEDIFF('00:00:01.99999', 1/3)
  00:00:01.66665 (the quotient was rounded to its shown scale first).
- Integer + - * with an UNSIGNED-typed operand (a hex literal, a bit
  operator, CAST AS UNSIGNED, an UNSIGNED column) whose result passes
  BIGINT is BIGINT UNSIGNED as in MySQL 8.4: 9223372036854775807 + 0x41
  is 9223372036854775872 (it was 1690); only results past 2^64-1 fail.
- Date functions read digit text with a zero month or day as MySQL 8.4
  does (MONTH('20240100') is 1, DATE_FORMAT of it '2024-01-00', it was
  NULL), and DATE() of a zero date follows the session's NO_ZERO_DATE /
  NO_ZERO_IN_DATE: NULL under MySQL's default sql_mode, the zero date
  (numbers too, DATE(20240100)) without them.
- A CREATE TABLE with several foreign keys over the same columns gets
  the index MySQL 8.4 generates: named after the last of them and placed
  there, and none for a foreign key whose columns start another foreign
  key's (FOREIGN KEY (a) ..., FOREIGN KEY (a, b) ... is indexed by (a, b)
  alone).
- ALTER TABLE runs as MySQL 8.4's ALGORITHM=COPY, for its foreign key
  column rules (1846, 1832), when it adds a STORED generated column,
  changes a generated column, or adds or drops a VIRTUAL one with other
  actions INSTANT cannot take. Dropping a column that narrows a key to
  the columns of a generated foreign key index drops that index, as
  MySQL does.
- SHOW CREATE TABLE lists a UNIQUE key that CREATE TABLE defines before
  the PRIMARY KEY making its column NOT NULL (or that an ALTER TABLE ADD
  PRIMARY KEY makes so) with the keys over nullable columns, until the
  table's next ALTER TABLE, as MySQL 8.4 orders them; duplicate key
  errors name keys in the same order.
- CONV, BIN and OCT read a DOUBLE argument through its text as MySQL
  8.4 does (BIN(1e19) is 1, OCT(2.5e20) 2), and an integer value in a
  DECIMAL-typed result keeps its digits in string contexts:
  CONCAT(IFNULL(123456789012345678, 2.5)) is '123456789012345678.0' (it
  went through a float64, ...680.0). CAST(x AS SIGNED/UNSIGNED) and
  integer columns count as integers next to a DECIMAL (IFNULL(i, 2.5)
  of 5 is '5.0', CAST(7 AS SIGNED) / 2 is 3.5000).
- ALTER TABLE follows MySQL 8.4's ALGORITHM=COPY rules for foreign
  key columns: with ALGORITHM=COPY, or ADD FOREIGN KEY while foreign
  key checks are on, renaming a column a foreign key uses is 1846, and
  with checks on making it NOT NULL, narrowing it or changing its type
  is 1832 (1833 for another table's key on it); ADD FOREIGN KEY with
  ALGORITHM=INPLACE needs foreign_key_checks=OFF (1846). An enforced
  ADD CHECK and a column type change run as ALGORITHM=COPY too.
  ALGORITHM and LOCK take their value without "=" too, and a CHECK
  dropped twice in one ALTER TABLE is dropped once, as in MySQL (it was
  3821).
- ROUND of a DATE/DATETIME/TIME value rounds its number half to even
  as MySQL 8.4 does (it reads it as a DOUBLE):
  ROUND(CAST('2024-02-29 13:45:10.5' AS DATETIME(1))) is 20240229134510.
- a DIV b is BIGINT UNSIGNED when an operand is, as in MySQL 8.4, so
  0 - (0x41 DIV 2) is 1690 (it was -32), and a negative quotient of
  an unsigned operand and a DECIMAL, DOUBLE or string one is 1690 too
  (0x41 DIV '-3.5e1' was -1).
- Bit operators work on binary strings as MySQL 8.4 does when their
  operands are binary strings that are no hex, bit or NULL literals:
  CHAR(1, 128) << 1 is 0x0300, ~CHAR(1, 254) 0xFE01, BINARY 'A' & 0x7F
  0x41 and BIT_COUNT(CHAR(255, 1)) 9 (all read the strings as 0);
  operands of different lengths are 3513, and results are VARBINARY.
  CHAR(n, ...) without USING is a binary string (VARBINARY(4n)), as is
  BINARY x (VARBINARY): CHARSET(CHAR(65)) is 'binary' and CHAR(65) LIKE
  'a' 0.
- VALUES(col) warns as MySQL 8.4 does: 1287 for each call in ON
  DUPLICATE KEY UPDATE, and outside it (where it failed with "unknown
  function") it is NULL with warning 1681.
- BINARY x is a binary string, as MySQL 8.4 types it: string functions
  work on its bytes (LEFT(BINARY 'ß', 1) is 0xC3, CHAR_LENGTH 2), it
  matches LIKE by bytes, CHARSET()/COLLATION() of it, of hex literals and
  of CAST AS BINARY are 'binary', and REGEXP with it next to a character
  string is 3995 (it was a utf8mb4_bin string).
- SOUNDEX of a binary string skips its bytes past ASCII, as MySQL 8.4's
  binary character set has only ASCII letters: SOUNDEX(BINARY 'ßtest') is
  T230 and '' SOUNDS LIKE CONCAT('ß', 0x) is 1.
- CHAR() reads DATE/DATETIME/TIME arguments as their numbers, as MySQL
  8.4 does: CHAR(SEC_TO_TIME(5)) is 0x05 and CHAR(DATE('2024-01-01'))
  the bytes of 20240101 (they read the text's leading number).
- An IF/CASE that chooses a hex or bit literal is that literal's number
  in arithmetic, comparisons with numbers, NOT, conditions and numeric
  functions (IF(1, 0x41, '') + 0 is 65; it read the string 'A' as 0),
  and its bytes in string contexts, as MySQL 8.4 reads the chosen branch.
- Date and time functions (DAY, LAST_DAY, QUARTER, HOUR, DATE_FORMAT,
  DATEDIFF, ...) read an IF/CASE argument through the branch it chooses,
  as MySQL 8.4 does: LAST_DAY(IF(1, 1e3, ' 5 ')) is 2000-10-31 (it read
  the IF's string '1000' and was NULL).
- DIV with an unsigned operand (an UNSIGNED column, CAST AS UNSIGNED, a
  hex literal) and a negative quotient is 1690, as MySQL 8.4 types it
  (CAST(1 AS UNSIGNED) DIV -1 returned -1).
- A long literal regular expression compiles in linear time: REGEXP
  SPACE(6382179) compiled for hours while holding the catalog's read
  lock, so DDL behind it and then every statement waited (the parser
  copied the literal run at each character).
- GREATEST/LEAST of a DATE and numbers are a DATE (GREATEST(d,
  20250101123000) is 2025-01-01, not a DATETIME) and read as its number
  in arithmetic; a hex literal is BIGINT UNSIGNED in + - * (0x41 - 66 is
  1690, written as MySQL does), a bit literal stays signed, as MySQL 8.4
  types them.
- ABS/CEIL/FLOOR/ROUND/TRUNCATE of a string are DOUBLE (ROUND(ABS('2.5'))
  is 2, JSON_ARRAY(CEIL('1')) [1.0], TIMEDIFF(-10, CEIL('')) six digits);
  IF/CASE read a chosen DATE branch's number next to arithmetic or other
  string branches (IF(1, LAST_DAY(d), 'x') + 0 is 20240229); TIME
  functions read a number below 1e10 that is no TIME as NULL
  (SECOND(323032342)); SEC_TO_TIME takes GREATEST/LEAST's scale, as
  MySQL 8.4 does.
- A DECIMAL or TRUE/FALSE written to a DATE/DATETIME column is named in
  its 1292 as MySQL 8.4 words it ('0.0', '3.0', '0'; they read '0', '3'
  and 'false').
- UNIX_TIMESTAMP of a number keeps its decimals in string contexts
  (CONCAT(UNIX_TIMESTAMP(20240101.5)) is '1704067200.0', six for a
  DOUBLE), as MySQL 8.4 prints them.
- LPAD, RPAD and INSERT count characters or bytes by the string they
  change: LPAD('ß', 3, 0x61) is 'aaß' and INSERT('ßa', 2, 1, 0x62) 'ßb'
  as in MySQL 8.4 (a binary pad or insertion made them count bytes).
- SEC_TO_TIME, TIME and MAKETIME give an IF/CASE/IFNULL/COALESCE
  argument the fractional digits of its branches' type, whichever branch
  gives the value (SEC_TO_TIME(IF(c, 0, 2.5)) is 00:00:00.0), and QUOTE,
  MID, INSERT, SUBSTRING_INDEX, SPACE, ELT and HEX of constants compared
  with a DATE expression are folded first and refused with 1525 like
  other constant strings, as MySQL 8.4 does.
- ADDTIME/SUBTIME of a date-time keep a number argument's fractional
  digits (ADDTIME('2024-02-29 13:45:10.5', -0.75) is '... 09.750000', it
  was '... 09.700000'), and IFNULL/COALESCE with a TRUE/FALSE branch next
  to a DECIMAL write the DECIMAL's scale ('0.00000').
- IF and CASE read a chosen DATE/DATETIME/TIME branch as its number in
  number contexts (ABS(IF(c, t, 1)) is 100000 for t 10:00:00; it was 10),
  while IFNULL/COALESCE with a number branch stay strings as in MySQL 8.4
  (IFNULL(t, 2) + 0 is 10); ROUND/TRUNCATE(x, n) of a DECIMAL write no more
  digits than x has in string contexts (CAST(ROUND(2.5, 2) AS CHAR) is
  '2.5', it was '2.50').
- ADDTIME/SUBTIME read date text without a time ('2024-02-29',
  '2024/02/29', '2024-02-29x') as a TIME by its leading number and a DATE
  value as midnight, as MySQL 8.4 does: ADDTIME('2024-02-29', -1) is
  00:20:23 (it was 2024-02-28 23:59:59); TIME functions read such text
  the same way.
- TIME functions read text of more than fourteen digits by the date-time
  of its first fourteen, as MySQL 8.4 does: TIME('1111111111111111111')
  is 11:11:11 and TIME_TO_SEC(BIN(-1)) 40271 (they were NULL).
- INSERT(str, pos, len, new) checks pos against the string's byte length
  before counting characters, as MySQL 8.4 does: INSERT('💡', 2, 0, 'x')
  appends ('💡x'; it returned '💡').
- TIME, HOUR, MINUTE, SECOND, MICROSECOND, TIME_TO_SEC and TIME_FORMAT
  read a DATE value (a DATE column, CURDATE(), CAST AS DATE) as midnight
  and date text by its leading number, as MySQL 8.4 does: TIME(d) gave
  00:20:24 and MINUTE('2024-02-29') 0 (MySQL: 00:00:00 and 20).
- UNIX_TIMESTAMP of a date number with a fraction (20240101.5) reads it
  as midnight and a DOUBLE argument gives six decimals, as MySQL 8.4
  does; NULLIF of a DATE expression and a string that is no date is
  1525 like `=`.
- String functions count a binary string's bytes (UNHEX results, CAST AS
  BINARY, _binary literals, BINARY/VARBINARY/BLOB columns): LEFT,
  SUBSTRING, REVERSE, LPAD, CHAR_LENGTH, LOCATE and friends worked on
  characters and split UTF-8 sequences into U+FFFD, and UPPER/LOWER
  changed the case of binary results.
- MySQL sessions refuse a DATE or DATETIME expression (CAST AS DATE,
  CURDATE(), NOW(), DATE(), FROM_DAYS(), a column plus an INTERVAL)
  compared with a string constant that is no date with 1525, also in a
  SELECT without FROM and inside IF/COALESCE, and such an expression
  BETWEEN a text bound of no date reads the bound as the zero date, as
  MySQL 8.4 does.
- Regular expression functions given a binary string and a character
  string (`0x41 REGEXP 'a'`, a VARBINARY column against a VARCHAR one)
  fail with MySQL's 3995 instead of matching; UNHEX reads a DECIMAL
  argument as its text with the scale (UNHEX(1.0000) is NULL).
- String functions read an IF or CASE argument with the DECIMAL scale of
  the branch that produced it (`CONCAT(IF(1, 1.50, 2))` is '1.50'), and
  DATE_FORMAT of a date with a month and day 0 ('2000-10-00') formats
  weekday, day of year and week specifiers as MySQL does instead of
  returning NULL.
- A strict INSERT or UPDATE reports the first value that fails in the
  order the statement assigns them (the INSERT's column list, else the
  table's columns; the UPDATE's SET list), as MySQL 8.4 does: a value an
  ENUM or UNSIGNED column refuses (1265/1264) was reported only after
  every other column's conversion error, and in table order.
- ALTER TABLE ... MODIFY of a DECIMAL or FLOAT(M,D) column to a text or
  binary type writes each value with the old column's scale (DECIMAL(8,2)
  12 became '12', and a VARCHAR(3) target took it instead of failing with
  1406), of an ENUM or SET column to a numeric type stores the member's
  position or bit mask (the member's text was read as a number), and a
  value that becomes the zero date is refused under NO_ZERO_DATE (INT 0
  to DATE was stored as '0000-00-00'; a zero YEAR is named '0000').

## [0.9.0] - 2026-12-23

### Added

- Live MySQL v4 binary log server wiring (`-binlog-dir` /
  `COBALTDB_BINLOG_DIR`): resumes existing segments with `RepairSegmentTail`
  and the database's persisted `auto.cnf` `server_uuid` (`DB.ServerUUID`),
  records successful DDL and mutating DML (`INSERT`/`UPDATE`/`DELETE`/`REPLACE`)
  statements to the active segment as GTID-tagged `QUERY_EVENT`s, serves
  `COM_REGISTER_REPLICA`, `COM_BINLOG_DUMP_GTID` (with GTID skip filtering),
  `SHOW BINARY LOG STATUS` / `SHOW MASTER STATUS`, `SHOW BINARY LOGS`, and
  rotates segments on `FLUSH BINARY LOGS`.

### Fixed

- Over the MySQL protocol an empty string written to a BIT column stores 0
  (it was 1406), a BIGINT UNSIGNED value past BIGINT into a BIT(n) column
  is 1406 "Data too long" (1264 was given), and text written to a YEAR
  column whose leading number is no year ('838:59:59', '3000x') is 1264,
  as MySQL 8.4 does.
- An UPDATE of other columns keeps a row whose ENUM holds the error value
  '' a non-strict write or UPDATE IGNORE left (it failed with 1265): the
  check an ENUM or UNSIGNED type implies applies to written values only.
- IF, IIF, IFNULL, COALESCE, NULLIF, GREATEST, LEAST, CASE and MIN/MAX of
  numeric arguments written to a JSON column over the MySQL protocol are
  3140 ("not a JSON text, may need CAST"), as MySQL types them; a string
  branch still makes the result text parsed as JSON.
- A multi-table UPDATE converts a JSON extraction as a single-table one:
  3156 for a number written to a DATE/DATETIME/TIME column (1292 was
  given), 1265 for one naming no ENUM member.
- A DOUBLE written to a YEAR column is truncated, as MySQL's
  Field_year::store does (99.9e0 is 1999; rounding it to 100 failed as
  out of range), while DECIMAL and text values still round.
- A date-time number written to a TIME column is its time part rounded to
  the column's digits (19991231235959.999 is 24:00:00; it was refused),
  and a non-strict write of a date to a TIME column stores its leading
  number ('2024-02-29' is 00:20:24), as MySQL 8.4 does.
- ADDTIME/SUBTIME return NULL for a date-time second argument
  ('2024-02-29 13:45:10', 20240229010000), as MySQL does, and read a
  'T'-separated one by its leading number; ROUND of a hex literal with
  negative digits rounds half to even (ROUND(0x41, -1) is 60).
- AVG of integers is MySQL's DECIMAL quotient with nine fraction digits,
  truncated, also on the byte-level fast path: AVG(i) written to a TEXT or
  DECIMAL(30,10) column or embedded in JSON keeps MySQL's digits
  (306783390.428571428; a float wrote 306783390.428571403).
- Bit operators (`& | ^ << >> ~`), CRC32, UUID_SHORT, INET_ATON and the
  BIT_AND/OR/XOR aggregates are BIGINT UNSIGNED, as in MySQL, so + - *
  with one going negative fails with 1690 (`0 - CRC32('a')` returned a
  negative number).
- TIMEDIFF types its arguments as MySQL does: date text next to a time is
  read as a time by its leading number (`TIMEDIFF('2024-02-29',
  '00:00:00')` is 00:20:24; it was NULL), two DATE values subtract as
  date-times (24:00:00 for consecutive days), and a DATE with a DATETIME
  or a TIME is NULL.
- An ENUM or SET column used as a condition (`WHERE e`, `IF(e, ...)`,
  CASE WHEN, NOT, AND/OR) is its position or bit mask, as in MySQL: every
  member counts as true (text like 'b' read as false).
- DAYNAME() in a number context (arithmetic, comparisons with numbers,
  conditions) is WEEKDAY()'s number, as MySQL's weekday function gives
  it: DAYNAME('2024-02-29') + 0 is 3.
- A hex or bit literal in arithmetic is an integer, so a division by it
  is a DECIMAL (1 / 0x41 is 0.0154, not a float) and 0x41 % 3.5 is 2.0.
- Arithmetic with a CHAR, VARCHAR, TEXT, BLOB, ENUM or SET column is a
  DOUBLE, as in MySQL: `y = s + 1` of '3.5' writes 4 to an INT column
  (half to even; it wrote 5), and ROUND, SUM/AVG and JSON embedding treat
  it as a DOUBLE.
- COLLATION() of MAKE_SET, ELT, REPEAT, EXPORT_SET (and REGEXP_SUBSTR /
  REGEXP_REPLACE) of literals reports the connection's collation (it read
  utf8mb4_bin), and a regular expression built by REGEXP_SUBSTR of
  literals matches case-insensitively under a `_ci` connection, as MySQL
  does.
- A TIME column compared with a date ('2024-01-01') compares as text, as
  MySQL does (it was read as 00:00:00), while a BETWEEN bound reads the
  date's leading number. CAST(... AS TIME) and TIME() read a date as its
  leading number ('2024-01-01' is 00:20:24), digits whose hours pass the
  range clipped to 838:59:59 ('20240101'; they were NULL), and CAST drops
  junk after a time ('10:30:00x' is 10:30:00, as TIME() did); HOUR()
  clips past 838:59:59.
- A bare ORDER BY or GROUP BY name that names two different select
  items fails with 1052 "Column 'v' in order clause is ambiguous" ("in
  group statement" for GROUP BY), as MySQL's find_item_in_list does:
  `SELECT id AS v, v FROM t ORDER BY v`, `SELECT t.v, u.v FROM t JOIN u
  USING (id) ORDER BY v` and `SELECT * FROM t JOIN u USING (id) ORDER BY
  v` sorted by one of them. A HAVING moved into WHERE names the having
  clause in its 1052, as MySQL does.
- Over the MySQL protocol an UPDATE, DELETE or INSERT ... SELECT
  comparing a DATE, DATETIME or TIMESTAMP column with a string of no date
  fails with 1292 "Incorrect date value: 'abc' for column 'd' at row 1"
  in a strict session (IN list items and BETWEEN bounds too), and with
  1525 otherwise or with IGNORE, as MySQL 8.4 does (it changed nothing
  and succeeded).
- Date functions and CAST read text made of digits as MySQL's
  str_to_datetime does, by part widths: DATE('12121') is 2012-12-01 (it
  was NULL), DATE('121') NULL (it was 2000-01-21, the number's reading),
  CAST('1212121' AS DATETIME) 2012-12-12 01:00:00, DATE_ADD, TIMESTAMP,
  UNIX_TIMESTAMP and the other date functions too; numbers keep the
  number reading (DATE(121) is 2000-01-21). A DATE/DATETIME column
  compared with such text, or with text after leading spaces or a
  delimited date followed by junk ('2012-12-01 junk'), converts it as
  MySQL does (they matched nothing).
- Over the MySQL protocol a SELECT comparing a DATE, DATETIME or
  TIMESTAMP column with a string literal that is no value of its type
  ('abc', '', '2012-02-30', '121', a zero date NO_ZERO_DATE refuses)
  fails with 1525 "Incorrect DATE value: 'abc'", as MySQL 8.4 does (it
  returned no rows). BETWEEN, IN lists and TIME/YEAR columns are not
  checked, as in MySQL.
- Over the MySQL protocol a JSON column refuses what MySQL refuses:
  NOW(), CURDATE(), CAST AS DATE and (SELECT d FROM t) are 3140 "not a
  JSON text, may need CAST" (they were stored as JSON strings or refused
  with a parse error), and so is (SELECT 1); a hex literal, a _binary
  string and a BLOB/VARBINARY column are 3144 "Cannot create a JSON value
  from a string with CHARACTER SET 'binary'" (they were stored). A DATE
  or TIME column copied in is still its text, which MySQL parses.
- A DOUBLE written to a TEXT or BLOB column takes MySQL's text: a FLOAT
  column copied in is its six-digit text (1.2345678e-5 is '0.0000123457',
  1e14 '1e14'), a DOUBLE column its my_gcvt text and any other DOUBLE
  value String::set_real's 22 characters (FLOAT x * 1 is
  '1.2345678442216013e-5'); a whole DOUBLE (-1000) is my_gcvt text in
  CHAR/VARCHAR(n) too ('-1e3' in CHAR(4)), and one that does not fit is
  my_gcvt's first n characters with warning 1265 under IGNORE or outside
  strict mode.
- A DECIMAL written to a BIT column is rounded half away from zero (2.5
  stores 3) and a negative one is 1264 "Out of range" (0 with that
  warning outside strict mode; it was 1406, or every bit set), as MySQL's
  Field_bit::store_decimal. BIT(64) columns are BIT columns: text is
  written as its bytes, DOUBLEs are truncated, and values with the top bit
  set read as unsigned (b'1111...' + 0 is 18446744073709551615; it was
  1690).
- Warnings of INSERT ... SELECT conversions and UPDATE SET values name
  the row they come from (they said row 1).
- A DOUBLE written to a CHAR/VARCHAR(n) column is MySQL's my_gcvt text in
  n characters: 3221225470.5 into VARCHAR(8) stores '3.2212e9' (it was
  1406 in strict mode), 1.0000001 stores '1' (it was cut to '1.000000'),
  and 1e-5 into a wide column '0.00001'.
- Over the MySQL protocol a number written to a JSON column (a literal, a
  numeric column, arithmetic, SUM, JSON_LENGTH, TRUE) is refused with
  MySQL's 3140 "not a JSON text, may need CAST"; CAST(n AS JSON), JSON
  extractions and strings are still stored.
- A SELECT alias named in the WHERE clause or the select list of a query
  over a derived table or view was accepted (MySQL's 1054; in a window's
  PARTITION BY or ORDER BY worded 'window partition by' / 'window order
  by'), a USING column missing from one side of its join was not reported
  (1054 'from clause'), and an unknown column inside a derived table went
  to MySQL clients as 1105 instead of 1054.
- Over the MySQL protocol, text written to a BIT column is its bytes even
  when it reads as a number ('7' stored 7, MySQL stores 0x37), and an ENUM
  or SET column copied into a BIT column is its position or bit mask (it
  was the member's text). Digit text written to a DATE/DATETIME/TIMESTAMP
  column is read as MySQL reads text ('12121' is 2012-12-01, '121' and
  '1212' no date), not as a number.
- An ALTER TABLE with several column positions (`ADD COLUMN e INT FIRST,
  MODIFY d INT FIRST`) placed the columns in another order than MySQL: the
  FIRST/AFTER moves of MODIFY and CHANGE now come with the added columns,
  in statement order, after every in-place change.
- Column DEFAULTs MySQL 8.4 refuses were accepted: over the MySQL protocol
  a literal DEFAULT of a TEXT, BLOB or JSON column (1101; outside strict
  mode an empty string is dropped with a warning) and any ALTER COLUMN SET
  DEFAULT of one, and in every session a negative DEFAULT of an UNSIGNED
  column, TIME DEFAULT '', and DATE/DATETIME DEFAULT 0 or '0' under
  NO_ZERO_DATE (1067). DECIMAL DEFAULT '12abc' is MySQL's 1366 when strict
  (it was 1067) and 12.00 with a note otherwise, and SHOW CREATE TABLE
  prints a DECIMAL DEFAULT -0.0 as '0.00'.

## [0.8.0] - 2026-12-23

### Added

- Offline encryption key rotation: `storage.RotateEncryptedDatabase` and
  `cobaltdb-cli -path <db> rekey -old-key-file <f> -new-key-file <f>`
  re-encrypt a closed database file atomically after verifying no
  uncheckpointed WAL exists.
- Persistent `server_uuid` in `<data_dir>/auto.cnf` (MySQL format, atomic
  `0600` write on read-write opens; read-only opens never create it).
- Core MySQL v4 binary log and GTID library (`pkg/binlog`): `GTIDSet` /
  `GTIDAllocator`, CRC32-checksummed v4 `Writer` with rotation and
  `binlog.index`, `TABLE_MAP_EVENT` and `WRITE`/`UPDATE`/`DELETE_ROWS_EVENTv2`,
  `RepairSegmentTail` crash recovery, `COM_REGISTER_REPLICA` /
  `COM_BINLOG_DUMP_GTID` decoders, and GTID-filtering `StreamEvents` /
  `StreamIndex` readers. Live engine/protocol wiring remains follow-up work
  (see `docs/BINLOG_GTID_DESIGN.md`).
- Correlated scalar subqueries now inherit outer column wire metadata types
  across nested scopes (`SELECT (SELECT (SELECT id)) FROM t` reports `INT`),
  while nearest-scope shadowing is preserved.
- MySQL 8.4 DDL/error compatibility: `FLOAT`/`DOUBLE`/`REAL`/`DOUBLE PRECISION`
  `AUTO_INCREMENT` columns fail with `1063`, `Unknown system variable` errors
  map to `1193` (`HY000`), and `LOCK TABLES ... LOW_PRIORITY WRITE` is
  rejected by the parser.
- SERIALIZABLE transactions read as in InnoDB: each plain SELECT of an
  explicit transaction (or any with autocommit off) is a locking read FOR
  SHARE of current rows, subqueries, derived tables, CTEs and set
  operation branches included, so another transaction's write to a row
  it read waits for its end (1205 after innodb_lock_wait_timeout), and
  its read of a row another transaction wrote waits; autocommitted
  SELECTs stay consistent reads. SERIALIZABLE transactions previously
  read a REPEATABLE READ snapshot and locked nothing.
- Gap locks: in REPEATABLE READ and SERIALIZABLE sessions, locking
  reads, UPDATEs and DELETEs hold back other transactions' inserts into
  what they read, as InnoDB's next-key locks do. Through an integer
  primary key they lock the rows in the ranges read and the gaps to the
  neighbouring rows, as MySQL 8.4 chooses them (a missing key locks the
  gap around it, `id > 5` up to the end, an existing bound row ends the
  range); through a secondary index or another key type they lock the
  values read; a full scan locks the table. Two transactions inserting
  into each other's gap deadlock (1213). READ COMMITTED takes no gap
  locks. Autocommitted `SELECT ... FOR UPDATE` / `FOR SHARE` now wait for
  rows other transactions hold instead of reading past their locks.
- Transaction isolation and access mode follow MySQL's scopes: `SET
  GLOBAL transaction_isolation` / `transaction_read_only` (and `SET
  GLOBAL TRANSACTION ...`) set the server's values, which new sessions
  start with and `@@GLOBAL`, `SHOW GLOBAL VARIABLES` and
  `GLOBAL_VARIABLES` report (administrators only over the MySQL protocol,
  1227); `SET @@transaction_isolation` without a scope applies to the next
  transaction only, as `SET TRANSACTION` does, and an autocommit
  statement reading or writing a table uses that setting up; levels may be
  given by number (0-3) or `DEFAULT`, other values fail with 1231. The
  server takes its level from `-transaction-isolation` or `[mysql]
  transaction_isolation` (READ-COMMITTED by default).
- MySQL connections convert every MySQL 8.4 character set, not only
  latin1: SET NAMES sjis, cp932, ujis, eucjpms, gbk, gb2312, gb18030,
  big5, euckr and the single-byte sets (cp1250, cp1251, koi8r, latin2,
  ...) convert statement text, prepared parameters, results, column
  metadata and errors with MySQL's own conversion tables (`pkg/charset`);
  character_set_results may also be ucs2/utf16/utf16le/utf32. Unknown
  character sets fail with 1115 and client sets MySQL refuses with 1231.
  `_utf8mb4 0x...`-style introduced hex literals are text, as in MySQL.
- Regular expressions run on a new ICU-compatible matcher
  (`pkg/icuregex`) instead of Go's `regexp`: back-references,
  look-ahead and look-behind, possessive quantifiers, atomic groups,
  `\Q...\E`, character set operations, ICU's Unicode classes and full
  case folding, the `u` match type, ICU's empty-match iteration in
  REGEXP_REPLACE and REGEXP_INSTR, and MySQL's default
  `regexp_time_limit` / `regexp_stack_limit` (errors 3699 / 3698). Patterns
  that used to fail with 3690 now run, and errors carry ICU's codes and
  positions.
- Read-only opens: `CoreStorage.ReadOnly` (CLI `-readonly`) opens an
  existing database under a shared file lock without writing anything
  (no WAL replay, salt, journal or page writes); writes fail with
  `ErrReadOnlyDatabase`, and a database with uncheckpointed WAL records
  must be opened read-write first.
- Encrypted backups: `-backup-encrypt` with `-backup-key-file` (or
  `COBALTDB_BACKUP_ENCRYPT` / `COBALTDB_BACKUP_KEY_FILE`) compresses and
  encrypts backup files and their WAL copies with AES-256-GCM. Backups
  record the WAL LSN window they cover.
- The MySQL server supports `CLIENT_DEPRECATE_EOF`, `CLIENT_COMPRESS`
  (zlib framing from the authentication OK packet on),
  `CLIENT_SESSION_TRACK` (OK packets report changes of the default
  database and of the tracked system variables: MySQL's default list and
  `sql_mode`) and `CLIENT_CONNECT_ATTRS` (attributes listed in
  `performance_schema.session_connect_attrs` and
  `session_account_connect_attrs`).
  `-circuit-breaker` now also protects MySQL protocol statements (error
  1040 while open), and `-addr ""` runs a MySQL-only server.
- `SET TRANSACTION ISOLATION LEVEL` and `transaction_isolation` are kept;
  REPEATABLE READ and SERIALIZABLE transactions read one snapshot.
- With an audit log, data statements are logged with their text,
  duration, row count and client address; user management is logged too.
- Embedded API: `EmbeddedOptions`, `Rows.Err`, `Tx.QueryRow`, `Tx.Park`,
  `ErrNoRows`, `sql.Scanner` scan targets; the `database/sql` driver
  implements `Pinger`, `Validator`, `SessionResetter` and
  `NamedValueChecker`.
- Point-in-time recovery to a wall-clock time:
  `CoreStorage.RecoverUntilTime` (CLI `-recover-until`, RFC 3339)
  replays committed transactions only up to that time. With
  `CoreStorage.WALArchiveDir` (server and CLI `-wal-archive-dir`,
  `COBALTDB_WAL_ARCHIVE_DIR`) every checkpoint first copies the log it
  retires into the directory as `wal_<first LSN>_<last LSN>.wal`, and
  `CoreStorage.RecoverWALArchiveDir` (CLI `-recover-wal-archive-dir`)
  replays those segments before the active log, so a recovery can reach
  back past several checkpoints. The CLI's `backup verify <id>` checks a
  backup and its chain; the Go SDK takes the same options.
- `ST_Union`, `ST_Intersection`, `ST_Difference` and `ST_SymDifference`
  of Cartesian geometries. Polygons go through a boolean overlay and give
  MySQL 8.4's point sets in its orientation (shells counterclockwise,
  holes clockwise); Boost's vertex order and the last digit of a computed
  crossing point can differ. Lines in a result lose the parts a polygon
  covers. Geographic spatial reference systems are refused.
- `ST_Buffer` of linestrings, polygons, multi-geometries and collections
  (Cartesian), with MySQL's join, end and point strategies and its
  argument errors; a negative distance shrinks polygons. The areas are
  MySQL 8.4's; the vertex order can differ. `ST_Buffer_Strategy` refuses
  more than 65,536 points per circle (3134).
- `performance_schema.processlist`, `setup_consumers` and
  `events_statements_summary_global_by_event_name`, and
  `information_schema.INNODB_TABLES` and `INNODB_INDEXES`.
- `EXPLAIN ANALYZE` adds the statement's measured time and rows
  (`actual time=... rows=... loops=...`), and the tree format names
  covering index scans and full-text index searches.
- Status variables `Select_covering_index`, `Select_fulltext_prune` and
  `Select_partition_prunes`, and the Prometheus counters
  `cobaltdb_select_scans_total`, `cobaltdb_covering_index_scans_total`,
  `cobaltdb_fts_index_prunes_total` and `cobaltdb_partition_prunes_total`.

### Security

- Spilled query and transaction data in scratch files is encrypted with
  a per-file key held only in memory.
- A grant scoped to one database no longer lists another database's
  tables; `ALTER USER ... IDENTIFIED BY` ends the user's active sessions;
  server-side file reads need an administrator; the CSV wrapper
  re-checks its allowed directories when it reopens a file.

### Changed

- Row-level-security reads no longer lock the catalog exclusively:
  concurrent SELECTs as different users run in parallel.
- A buffer pool page miss is read outside the pool lock (one load per
  page), and each database has its own checkpoint gate, so a checkpoint
  of one database no longer stalls writers of another.
- An equality lookup picks the most selective indexed conjunct (primary
  key, UNIQUE, then ANALYZE distinct counts); `VACUUM` works in bounded
  chunks; Prometheus metrics aggregate every open database.
- The unused `pkg/wasm` prototype and `pkg/pool` were removed.

- A single-table `SELECT` with `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`
  or `NTH_VALUE` window functions sent to a MySQL client no longer holds
  every row in memory: like ranking and aggregate windows, the rows are
  sorted by their window keys through the external sort and the values
  are set as they go out (`LEAD` holds the next n rows, n at most 4096;
  `FIRST_VALUE`, `LAST_VALUE` and `NTH_VALUE` without a frame, offsets and
  row numbers as integer literals). `NTILE`, `PERCENT_RANK` and
  `CUME_DIST` stream too, holding each partition's rows (in a scratch file
  past 32 MiB) until its row count is known: `SELECT id, NTILE(10) OVER
  (ORDER BY k)` over 1M rows went from 628 MB to 199 MB and from 3.7 s to
  2.4 s. On 1M rows, `SELECT id, LAG(c) OVER
  (ORDER BY k) FROM t` went from 837 MB to 188 MB and from 4.0 s to
  2.4 s, and a `FIRST_VALUE`/`LAST_VALUE` pair over 1,000 partitions from
  939 MB to 174 MB.
  A query with several different windows streams as a chain of sorts, one
  per run of functions over the same window (the order of the in-memory
  evaluation is kept): `SELECT id, NTILE(4) OVER (ORDER BY id), RANK()
  OVER (ORDER BY k) FROM t` over 1M rows went from 805 MB to 234 MB and
  from 4.2 s to 3.1 s.

- `UNION`, `INTERSECT`, `EXCEPT` and `SELECT DISTINCT` over large results
  use less memory to remember the rows they have met. Each row's key is
  found through a compact hash table (about 15 bytes a key, where a Go
  map and two side arrays took about 43), and only the first 4 MiB of
  the keys stay in memory before going to the scratch file (32 MiB
  before): the keys are read back only to confirm a repeat. On 1M rows,
  a `UNION` of two overlapping 600K-row halves went from 255 MB to
  156 MB, an `INTERSECT` of ids from 206 MB to 150 MB and
  `SELECT COUNT(*) FROM (SELECT DISTINCT c FROM t)` from 208 MB to
  144 MB, at the same speed.

- A grouped `SELECT` with a `WHERE` sent to a MySQL client (no `ORDER
  BY`, `DISTINCT` or `LIMIT`) no longer holds every group's row before
  the first goes out: the first read, which decides whether a result is
  large enough to stream, keeps the rows it grouped in a scratch file
  (its first 4,096 rows in memory) and sends them from it, instead of
  returning them all at once or grouping a second time. On 1M rows with
  632K groups, `SELECT k, COUNT(*) FROM t WHERE id > 0 GROUP BY k` went
  from 280 MB to 188 MB and the same with `MAX(c)` from 448 MB to 266 MB
  (about 0.3 s slower, for writing and reading the file). A grouped
  `SELECT` with an `IN (SELECT ...)` in its `WHERE` streams the same way.

- A single-table `SELECT` with a subquery (`EXISTS`, `IN (SELECT ...)`, a
  scalar subquery) sent to a MySQL client no longer holds its whole
  result before the first row goes out: it reads holding the catalog
  lock, so its rows go to a scratch file and are sent from it once the
  lock is released, as a join's rows are. A correlated `EXISTS` run as a
  semi-join keeps only the inner query's values, as `IN` does, not its
  rows. On 1M rows, `SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t t2
  WHERE t2.id = t.k)` went from 294 MB to 107 MB, the same with `ORDER BY
  c` from 542 MB to 215 MB, `SELECT COUNT(*) ... WHERE NOT EXISTS (...)`
  from 215 MB to 103 MB, and `SELECT id, (SELECT MAX(id) FROM t t2) FROM
  t WHERE k IN (SELECT id FROM t t3 WHERE id < 500000)` from 175 MB to
  105 MB.

- A `GROUP BY` without `WHERE`, `ORDER BY`, `DISTINCT` or `LIMIT` sent to a
  MySQL client no longer holds its whole result before the first row goes
  out: its groups' rows go to a scratch file as they are made and are sent
  from it once the catalog lock is released, as a join's rows are, and the
  statement is read once, on a snapshot, instead of being read first as a
  probe. On 1M rows with 632K groups, `SELECT k, GROUP_CONCAT(DISTINCT c)
  FROM t GROUP BY k` went from 549 MB to 255 MB and `SELECT k, COUNT(*),
  MIN(c) FROM t GROUP BY k` from 470 MB to 253 MB, for about 5% more CPU.
  The scratch file of a streamed join or grouping is now made only for a
  result past 4096 rows.

- `SELECT DISTINCT` over one table no longer keeps every value it has met
  in memory: it keeps a 64-bit hash of each, and the values themselves go
  to a scratch file past 32 MiB, as `UNION` does. On 1M distinct
  `CHAR(120)` values, `SELECT COUNT(*) FROM (SELECT DISTINCT c FROM t) x`
  went from 332 MB to 210 MB and `SELECT COUNT(*) FROM (SELECT DISTINCT
  k, c FROM t) x` from 366 MB to 191 MB.

- A `GROUP_CONCAT` with `ORDER BY` or `DISTINCT` inside an expression
  (`MD5(GROUP_CONCAT(DISTINCT c ORDER BY c))`, `LENGTH(GROUP_CONCAT(id
  ORDER BY c))`) no longer makes a single-table `GROUP BY` hold every row
  of the table: it streams and spills like the same aggregate in the
  select list. On 1M rows, `SELECT k % 1000, MD5(GROUP_CONCAT(DISTINCT c
  ORDER BY c)) FROM t GROUP BY 1` went from 929 MB to 162 MB and `SELECT
  k, LENGTH(GROUP_CONCAT(id ORDER BY c)) FROM t GROUP BY k` from 1.24 GB
  to 193 MB.

- `GROUP_CONCAT` with `ORDER BY` or `DISTINCT` in a streamed `GROUP BY`
  no longer keeps every group in memory: its groups go to scratch-file
  runs with the columns they hold, as other groupings' do, and the runs'
  rows are put back together in their order. On 1M rows, `SELECT k,
  GROUP_CONCAT(id ORDER BY c) FROM t GROUP BY k ORDER BY k LIMIT 3` went
  from 1.14 GB to 172 MB and `SELECT k, GROUP_CONCAT(DISTINCT c) FROM t
  GROUP BY k` from 789 MB to 536 MB.

- A `GROUP BY` whose groups MySQL reads backward through an index
  (`GROUP BY k ORDER BY k DESC` with an index on `k`) streams like other
  groupings when its aggregates do not depend on row order (COUNT,
  MIN/MAX, integer and DECIMAL SUM/AVG, GROUP_CONCAT with ORDER BY or
  DISTINCT): the table is read forward and each group takes its last
  row as the first one. It held every row of the table before. On 1M
  rows, `SELECT k, MIN(id) FROM t GROUP BY k ORDER BY k DESC LIMIT 3`
  went from 952 MB to 138 MB. Floating sums and GROUP_CONCAT without
  ORDER BY keep the full pass, as their results depend on the order.

- A top-level `UNION`, `INTERSECT` or `EXCEPT` with `ORDER BY ... LIMIT`
  streams its sides and keeps only the page's rows, instead of holding
  both sides whole and sorting them. On 1M rows, `SELECT id, c FROM t
  UNION ALL SELECT k, c FROM t ORDER BY c DESC LIMIT 5 OFFSET 10` went
  from 803 MB and 10.4 s to 88 MB and 3.1 s, and `SELECT k FROM t UNION
  SELECT id FROM t ORDER BY 1 LIMIT 3` from 399 MB to 194 MB.

- `x IN (SELECT ...)` over a text column and long `IN (...)` lists hold
  their values once: the lookup index keeps a hash and a position per
  key instead of a copy of each value's text in a hash map. On 1M rows,
  `c IN (SELECT c FROM t WHERE id % 2 = 0)` over 500K CHAR(120) values
  peaked at 516 MB and now 281 MB, at the same speed.

- `SELECT DISTINCT ... ORDER BY ... LIMIT` on one table keeps only the
  page's values while it reads the table, one row per value, instead of
  every row: on 1M rows `SELECT DISTINCT c FROM t ORDER BY c LIMIT 3`
  went from 580 MB and 5.0 s to 83 MB and 1.1 s. The row kept for each
  value is still the first of its rows in sorted order.

- A single-table `GROUP BY` with a `GROUP_CONCAT(... ORDER BY ...)` or
  `GROUP_CONCAT(DISTINCT ...)` streams like other grouped queries: each
  group keeps only the columns the `GROUP_CONCAT` reads, not its whole
  rows, and its value is computed from them as before. On 1M rows,
  `SELECT k % 100, GROUP_CONCAT(id ORDER BY id DESC) FROM t GROUP BY 1`
  peaked at 966 MB and now 162 MB (4.5 -> 1.8 s); `GROUP_CONCAT(DISTINCT
  c ORDER BY c) ... GROUP BY k` over 632K groups 1145 -> 777 MB.

- A single-table query with window functions and an ORDER BY no longer
  holds every row in memory: the windowed rows go through a second
  external sort by the ORDER BY on their way to the client, as rows
  without an ORDER BY already did. On 1M rows, `SELECT c, RANK() OVER
  (ORDER BY c) FROM t ORDER BY id DESC LIMIT 2` peaked at 1132 MB and now
  256 MB (6.4 -> 5.2 s); with `PARTITION BY k ... ORDER BY rn DESC, id`
  681 -> 183 MB.

- A top-level `INTERSECT` or `EXCEPT` [ALL] no longer holds both sides'
  rows: the right side is kept as one key per distinct row with a count,
  and the left rows go to the client as they are read (the ALL forms hold
  each distinct left row once). On a 1M-row table, peak memory of
  `SELECT k FROM t INTERSECT SELECT id FROM t` went from 440 MB to
  230 MB, `EXCEPT` from 344 MB to 209 MB, `INTERSECT ALL` from 499 MB to
  363 MB, and an `EXCEPT ALL` of 120-character strings from 757 MB to
  365 MB.
- A derived table that groups a join, such as
  `SELECT COUNT(*) FROM (SELECT a.id, COUNT(*) ... FROM t a JOIN t b ...
  GROUP BY a.id) d`, now passes its groups to the outer query a batch at
  a time, as single-table groups already did. Before, it returned every
  group at once. On a 1M-row table, peak memory went from 639 MB to
  219 MB for one group per row, and from 272 MB to 183 MB for 469K
  groups.
- `x IN (SELECT ...)` and `NOT IN` hold less memory and no longer slow to
  a crawl over large text results. The subquery's rows are read a batch
  at a time and only the values IN compares are kept, integers as a
  sorted array instead of a hash map. Text values that start with a
  letter were all filed under the same number key, so a text value that
  was not in the set was compared with every one of them: on a 1M-row
  table, `c IN (SELECT c FROM t WHERE id % 2 = 0)` over 500K strings ran
  for more than ten minutes and now takes 6.4 s (peak memory 712 MB ->
  512 MB), and `c NOT IN (SELECT ...)` of 1,000 strings went from 16.9 s
  to 4.0 s. `id IN (SELECT id FROM t WHERE k > 100)` went from 272 MB to
  104 MB.
- `INTERSECT` and `EXCEPT` (with or without `ALL`) in derived tables,
  views and CTEs no longer hold both sides' rows in memory. The right
  side keeps only a key per distinct row with a count, and the left
  side's rows are held until the right side ends. Past 32 MiB, the keys
  and the left rows each move to a scratch file. Results and row order
  are unchanged. Measured on a 1M-row table, peak memory went from
  364 MB to 199 MB for `SELECT COUNT(*) FROM (SELECT k FROM t INTERSECT
  SELECT id FROM t) x`, and from 688 MB to 256 MB for an `INTERSECT` of
  a 120-character text column.
- `COUNT`, `SUM`, `AVG`, `MIN` and `MAX` used as window functions without
  a frame clause are now computed as the rows stream out, as `ROW_NUMBER`
  and `RANK` already were. Window keys and arguments may now be
  expressions such as `PARTITION BY k % 100`, not only plain columns. The
  rows are sorted with the external sort, and each group of rows sharing
  the window's keys is held only until it ends, moving to a scratch file
  if it grows large. Measured on a 1M-row table, peak memory went from
  552 MB to 155 MB for `SUM(k) OVER (PARTITION BY k % 100 ORDER BY id)`,
  from 844 MB to 184 MB for `AVG`/`MAX` over `PARTITION BY k % 7`, and
  from 612 MB to 212 MB for `SUM(k) OVER ()`. These queries take about
  20% longer. Sorts by integer keys also compare faster. Results are
  unchanged.

- Grouped joins now write their groups to a scratch file when they pass
  the group memory budget, as single-table `GROUP BY` already did, and
  merge them at the end. A grouped query (join or not) ordered by an
  expression that is not in its select list, such as `GROUP BY id % 9
  ORDER BY 1`, now accumulates its groups as rows come instead of holding
  every row. Measured on a 1M-row table, peak memory went from 459 MB to
  146 MB for a join with 600K groups, from 702 MB to 199 MB with `SUM`,
  `MAX` and `ORDER BY ... LIMIT`, and from 1119 MB to 161 MB for `GROUP BY
  id % 500000 ORDER BY 1 DESC LIMIT 3`. The time is about the same.
  Results are unchanged.

- A grouped join with many groups (`SELECT a.k, COUNT(*) FROM t a JOIN t
  b ON ... GROUP BY a.k`) now keeps, for each group's first row, only the
  columns the query reads from it, instead of the whole joined row of
  both tables. Measured with 470K-600K groups of a 1M-row join of a table
  with two long `CHAR` columns, peak memory went from 790 MB to 445 MB,
  from 961 MB to 592 MB grouping by the joined table's column, and from
  1047 MB to 719 MB with `SUM`/`MAX` and `ORDER BY`. The queries are
  slightly faster. Results are unchanged.

- A derived table that groups its rows (`SELECT COUNT(*) FROM (SELECT
  k, COUNT(*) FROM t GROUP BY k) d`, the count ORMs send to paginate
  grouped queries) now passes its groups to the outer query in batches
  as it finishes them, when the outer query reads the rows one by one
  and the derived query has no `ORDER BY`, `DISTINCT` or `LIMIT`.
  Before, it held every group's row first. Groups that went to a
  scratch file are put back in their usual order by an external sort.
  Measured with 632K groups of a 1M-row table, peak memory went from
  264 MB to 177 MB for `COUNT(*)` and from 297 MB to about 170 MB for
  `SUM(x.n)`. The time is about the same. Results are unchanged.

- An aggregate over a derived table or a view evaluated as one
  (`SELECT SUM(x), MAX(y) FROM (SELECT ...) d`, also with GROUP BY) now
  folds the derived rows as they are read, instead of holding all of
  them first. This covers plain `COUNT`, `SUM`, `AVG`, `MIN` and `MAX`
  items, with or without GROUP BY, when the outer query has no
  `HAVING`, `ORDER BY` or `DISTINCT`. Before, only `COUNT` did this.
  Measured on a 1M-row table (peak memory):
  - `SELECT SUM(k), AVG(id), MIN(c) FROM (SELECT * FROM t) x`: 757 MB to
    82 MB.
  - `SELECT k % 10, COUNT(*), SUM(id) FROM (SELECT k, id FROM t) x GROUP BY k % 10`:
    278 MB to 82 MB.
  - `SELECT MAX(x.k) FROM (SELECT k FROM t) x`: 200 MB to 83 MB.

  Results are unchanged.

- A top-level `UNION` (without `ALL`) now sends its rows to MySQL
  clients as it reads them, as `UNION ALL` already did, instead of
  holding both sides. Repeated rows are found through a set of row keys
  that moves to a scratch file once it passes 32 MiB. Measured on a
  1M-row table:
  - `SELECT id FROM t UNION SELECT id FROM t LIMIT 3` went from 393 MB
    peak and 2.8 s to 81 MB and 0.5 s.
  - `SELECT id, c FROM t UNION SELECT id, c FROM t` went from 1065 MB to
    253 MB. It runs about 1.5 times slower (3.7 s to 5.4 s), because
    keys past the budget are read back from the scratch file to confirm
    a repeat.
  - `SELECT k FROM t UNION SELECT id FROM t` went from 364 MB to 193 MB.

  Results are unchanged. A UNION with `ORDER BY`, `INTERSECT` and
  `EXCEPT` still hold their rows.

- `COUNT(DISTINCT ...)`, and `SUM`/`AVG(DISTINCT ...)` of integer or
  DECIMAL columns, no longer keep every distinct value in memory for the
  whole statement. Once a GROUP BY (or an aggregate without GROUP BY)
  passes its 32 MiB memory budget, the distinct values are written to the
  same scratch file as the groups, sorted. At the end they are merged and
  each value is counted once per group, so no group's full set is held at
  once. Measured on a 1M-row table:
  - `SELECT k, COUNT(DISTINCT c) ... GROUP BY k` went from about 890 MB
    peak to 195 MB, and from 8–13 s to 6–11 s.
  - `SELECT COUNT(DISTINCT c)` went from about 350 MB to 160 MB.
  - `COUNT(DISTINCT k), SUM(DISTINCT k), AVG(DISTINCT id)` went from
    310 MB to 163 MB. It runs up to about 1.3 times slower, because each
    value is written out and read back.

  Results are unchanged. `GROUP_CONCAT(DISTINCT ...)` and DISTINCT sums
  of DOUBLE values still stay in memory.

- A GROUP BY whose select list puts aggregates inside expressions
  (`SUM(a) / COUNT(*)`, `ROUND(AVG(x), 1)`, `LENGTH(GROUP_CONCAT(c))`,
  `CASE WHEN COUNT(*) > n ...`) is now computed while the table is read,
  like one with plain aggregates, instead of holding every row of every
  group until the end. Each aggregate call gets its own running total, and
  the expression is evaluated once per group. Measured on a 1M-row table:
  `LENGTH(GROUP_CONCAT(c)) ... GROUP BY k` went from 1.27 GB to 179 MB peak
  (9.6 s to 5.2 s), `SUM(id) / COUNT(*), MAX(id) - MIN(id) ... GROUP BY k`
  from 1.16 GB to 155 MB, and a grouped join with `ROUND(AVG(t.id), 1)`
  from 799 MB to 89 MB. Results are unchanged. When every aggregate's
  partial results combine exactly (COUNT, MIN/MAX, GROUP_CONCAT, SUM/AVG
  of integer or DECIMAL columns), groups past the GROUP BY memory budget
  spill to a scratch file for these queries too.

- A joined table that no index serves and that the join reads whole is
  written to a scratch file once it passes 64 MiB
  (`COBALTDB_JOIN_SPILL_BYTES`, 0 turns it off), instead of being held in
  memory for the whole statement. The join reads it back a part at a time
  and returns the rows in the same order as before. Measured on a
  1M-row table: 500 MB to 228 MB peak for a 1,000 x 1M join, 438 MB to
  367 MB for a 1M x 1M join. A join of two tables that are both past the
  budget is slower (the file is read once per block of the main table:
  5.9 s to 8.3 s at 1M x 1M). RIGHT and FULL joins and joined
  derived tables, CTEs and views keep the table in memory.

- A single-table `SELECT`, simple aggregate or `GROUP BY` whose columns,
  the WHERE's included, one index holds whole is answered from the index
  without reading rows (`Using index` in EXPLAIN). Joins, `HAVING`,
  `AS OF`, subqueries, partitioned tables, row-level security and tables
  the transaction has written to still read rows.

- A prefix-keyed index (`KEY k (s(10))`, unique or not) now narrows `=`,
  `IN`, `LIKE 'prefix%'` (also with a prefix shorter than the key's) and
  ranges on its column to candidate rows that the WHERE checks again;
  such indexes were not used for lookups. EXPLAIN, of `UPDATE`, `DELETE`
  and joins too, reports the recheck.

- `SELECT`, `UPDATE` and `DELETE` on a partitioned table read only the
  partitions a WHERE over the partitioning column can match
  (comparisons, `IN`, `BETWEEN`, `IS NULL`, `AND`/`OR`), also for RANGE
  partitioning by `YEAR()`, `TO_DAYS()` or `UNIX_TIMESTAMP()` of a
  column; they read every partition before. EXPLAIN lists the partitions
  read.

- `MATCH ... AGAINST` over the columns of a FULLTEXT index reads only the
  rows that in-memory postings name instead of every row. The postings
  are built from one scan of the table and then kept current by its
  writes, each write costing only its row's words: on an 80,000-row disk
  table a write followed by a `MATCH` takes 7.2 ms, as long as the write
  alone. They are not persisted, and past 256 MiB per index
  (`catalog.SetFTSPostingsMaxBytes`) `MATCH` scans the table as before.

- Single-table scans decode only the columns the statement names, so an
  unnamed JSON or escaped text column no longer costs a full decode per
  row. On a 200,000-row wide table, `SELECT id ... WHERE a = 7` went from
  677 ms to 173 ms and `COUNT(*)` with a WHERE from 787 ms to 245 ms. A
  `LIMIT` without `ORDER BY` stops the paged scan at the limit instead of
  first walking the table's keys (`WHERE a = 7 LIMIT 100000`: 1954 ms to
  about 200 ms).

- Window functions with a ROWS frame (`n PRECEDING`, `CURRENT ROW`,
  `m FOLLOWING` up to 4096 rows, `UNBOUNDED PRECEDING` or
  `UNBOUNDED FOLLOWING`), a whole-partition frame or the default RANGE
  frame, including framed `FIRST_VALUE`, `LAST_VALUE` and `NTH_VALUE`,
  are computed as the rows stream out instead of over every row held in
  memory. Results are unchanged.

- A goroutine reading under a snapshot (a statement re-run on a read
  snapshot, a `WITH CONSISTENT SNAPSHOT` transaction) reads index
  candidates through the leaf cursor instead of one descent per key:
  2.2 times faster on 20,000 sorted keys.

### Fixed

- Date-time comparisons that returned wrong rows: a DATETIME column
  compared with `CAST('2024-01-31' AS DATE)` matched every time of that
  day (MySQL compares as DATETIME; `CAST(... AS DATE) = '2024-01-31
  10:11:12'` was true), a DATETIME(3) or TIMESTAMP(6) column compared with
  a date number (`d = 20240131`, IN, BETWEEN) or a number with a fraction
  (`ts = 20240131101112.123456`, an exact DECIMAL) found no row, and joins
  of DATETIME columns of two precisions found no pair. Number constants
  are now the column's value rounded to its digits, as in MySQL.
- A duplicate of a case-insensitive UNIQUE value the transaction itself
  had written reported the earlier row's spelling in its 1062 message
  (`Duplicate entry 'p'` for a written 'P'); it names the written value,
  as MySQL and the committed-holder path do.
- TIME and set operation digits: a constant compared with a TIME(fsp)
  column is rounded to its digits as in MySQL (`t1 = '10:00:00.47'` found
  no TIME(1) '10:00:00.5'), TIME columns of two precisions join, a UNION of
  DATETIME and DATETIME(3) (or TIME and TIME(1)) columns returned
  '... 00:00:00' and '... 00:00:00.000' as two rows, and a set operation's
  ORDER BY sorted negative TIME values as text.
- Outside strict mode a zero date written to a DATETIME(fsp)/TIMESTAMP(fsp)
  column was stored with its fraction twice (`0000-00-00
  00:00:00.000.000`), refused values became a zero date without the
  column's digits, dates with a zero month or day kept unrounded
  fractions, a TIMESTAMP kept a zero date with a time, and `d = 0` missed
  such zero dates; they are stored and compared as MySQL 8.4 does.
- `CREATE TABLE ... AS SELECT ST_Union(...)` (also ST_Intersection,
  ST_Difference, ST_SymDifference and the two-argument ST_SRID, ST_X,
  ST_Y, ST_Latitude, ST_Longitude) failed with "Incorrect string value":
  their geometry was typed as text. Spatial results now have MySQL 8.4's
  types: ST_AsText/ST_AsWKT longtext, ST_GeoHash varchar(100),
  ST_GeometryType varchar(15), predicates and counts int.
- Executable comments follow MySQL 8.4: exactly five version digits, a
  comment for a later version than the server's is skipped instead of
  run, a select item is named without the markers (`1 /*!80000+1*/` is
  `1 +1`, not `1 /*!80000+1`), and a version not followed by whitespace
  raises warning 4164.
- On a database without a WAL (`:memory:`, `cobaltdb-server -memory`)
  autocommit INSERT, UPDATE and DELETE did not wait for rows other
  transactions locked (FOR UPDATE/FOR SHARE, SERIALIZABLE reads, writes,
  gap locks): they wrote at once and the lock holder's COMMIT failed with
  a conflict. While a transaction holds locks they now run as implicit
  transactions that wait for them, as on disk databases and in MySQL.
- `SELECT COUNT(*)` and single SUM/AVG/MIN/MAX queries with FOR UPDATE or
  FOR SHARE locked no rows: their fast paths ran before the locking step.
- A view or CTE merged into a query with FOR UPDATE/FOR SHARE dropped the
  locking clause, so its rows were not locked.
- The MySQL server's circuit breaker counted lock wait timeouts (1205),
  deadlocks (1213) and NOWAIT refusals (3572) as backend failures ("lock
  wait timeout" matched "timeout"): a few contended rows opened it and
  every statement of the class was refused with 1040 until it closed.

- REPEATABLE READ sessions take their read view at the transaction's first
  consistent read, as InnoDB does, instead of at START TRANSACTION, so a
  commit made in between is seen. With autocommit off a SELECT of a table
  begins the transaction for its view. INSERT ... SELECT, UPDATE/DELETE
  subqueries and CREATE TABLE ... SELECT read current rows. A table
  created, truncated or altered after the view fails the read with 1412.
  ROLLBACK TO a savepoint set before the transaction did anything ends
  the view. WITH CONSISTENT SNAPSHOT under another chosen isolation level
  is ignored with warning 138. INSERT ... SELECT with the wrong number of
  columns is 1136, as in MySQL.
- An aggregate inside a subquery with its own FROM whose arguments read
  only the outer query's columns (`SELECT (SELECT COUNT(*) FROM c WHERE
  c.z < SUM(a.x)) FROM a`) now aggregates the outer query, as in MySQL:
  it failed with "unknown function: SUM", or, as the subquery's own
  aggregate, summed the outer row's value once per subquery row
  (`SELECT (SELECT SUM(a.x) FROM c LIMIT 1) FROM a` gave one row per row
  of a). Such an aggregate in WHERE, ON or GROUP BY, and a subquery's own
  aggregate in its WHERE, is error 1111.
- Correlated subqueries whose derived tables read the outer query
  (`(SELECT COUNT(*) FROM (SELECT * FROM b WHERE b.aid = a.id) d)`) and
  subqueries with UNION, INTERSECT or EXCEPT that read it now see the
  outer row, as MySQL 8.0.14 and later do; they returned wrong rows or
  failed with "Unknown column". A column qualified by a name no table in
  scope has (`SELECT * FROM b WHERE b.aid = a.id`) fails with 1054 instead
  of reading the column of that name from another table.
- WKT input refuses a MULTIPOINT that mixes `(x y)` and bare `x y`
  points and the `GEOMCOLLECTION` keyword, as MySQL does (3037).
- WKT output writes coordinates below 1 whose fixed form would pass 25
  characters with an exponent, as MySQL does: `POINT(-1.0718754395722282e-15 0)`.
- Rows of a query with window functions that its ORDER BY finds equal
  come in the window's order, as in MySQL: `SELECT id, g, ROW_NUMBER()
  OVER (ORDER BY v) FROM t ORDER BY g` lists each `g`'s rows by `v`. They
  came in table order.

- A set operation over a `DATE` column and a `DATETIME` expression
  (`d + INTERVAL 0 SECOND`, `TIMESTAMP(d)`) compares the dates as
  midnight date-times too: `SELECT d FROM t UNION SELECT d + INTERVAL 0
  SECOND FROM t` returned every date twice, once in each form. A `DATE`
  expression (`d + INTERVAL 1 DAY`, `DATE(dt)`) keeps the column a `DATE`.

- A set operation over a `DATE` and a `DATETIME` or `TIMESTAMP` column
  compares the dates as midnight date-times, as MySQL does: the column
  is a `DATETIME`. `SELECT d FROM t UNION SELECT dt FROM t` returned
  `2024-01-05 00:00:00` twice when `d` held '2024-01-05' and `dt`
  '2024-01-05 00:00:00', and `INTERSECT` did not match them; top-level,
  derived-table and CTE forms were affected.

- `INTERSECT ALL` and `EXCEPT ALL` return their rows in MySQL 8.4's
  order. MySQL gives each distinct left row once, in the order the rows
  first appear, repeated as many times as the result keeps it: left
  5, 3, 5, 7 `INTERSECT ALL` right 5, 5, 3 is 5, 5, 3. Top-level
  `INTERSECT ALL` came out in Go map order, which changed from run to run;
  `EXCEPT ALL` and derived results came in the left rows' order (5, 3, 5).
  Under a case-insensitive collation every copy is now spelled like the
  first row, as in MySQL ('b', 'b' rather than 'b', 'B').

- A read-only Web UI token can no longer run a data-changing statement through
  a CTE. The Web UI classified a statement by its first keyword and mapped
  every `WITH` to a read, but the dialect parses `WITH ... INSERT|UPDATE|
  DELETE`; such a statement was authorized as a read and executed as one, so
  a `readonly` token could modify data (`WITH c AS (SELECT 1) UPDATE t SET
  ... RETURNING id`). A `WITH` statement is now classified by what it does, as
  the MySQL protocol and the native server already do.

- A ROLLBACK no longer waits for a WAL fsync. Every rollback logged a
  record and waited for the next sync, and an autocommit statement that
  finds a row locked rolls back before it waits for the lock, so it also
  queued behind other sessions' commit fsyncs. The record is now logged
  only for transactions that wrote to the log before COMMIT, without a
  sync wait. This was the cause of the intermittent
  `TestCommitDoesNotHoldLocksThroughFsync` failure on CI.

## [v0.7.1] - 2026-12-02

### Fixed

- When every page in the buffer pool is pinned, the pool takes the page it
  needs past its capacity and evicts back under it once pages are
  unpinned. It failed with "buffer pool is full" instead, which could fail
  a COMMIT while applying writes its WAL already held; a 48-page pool hit
  it under a concurrent scan. `BufferPoolStats.OverflowCount` counts such
  pages.
- `make race` gives the test run 30 minutes: the engine package under the
  race detector passed Go's 10-minute default on CI runners.
- `TestStartSlaveUsesDialTimeoutAndHandshakeDeadlines` no longer fails when
  the slave's streaming loop reads before the test stops it.

## [v0.7.0] - 2026-12-02

This release covers every change since v0.6.0 (the v0.6.1 tag carried no
notes of its own). It is a large one: the server now follows MySQL 8.4's
SQL and protocol, and tables live on disk in paged B+trees instead of in
memory. Databases written by earlier versions are converted when opened;
keep a backup of the file first, since a converted database cannot be
opened by an older version.

### Highlights

- **MySQL 8.4 compatibility.** `sql_mode`, collations, exact DECIMAL, JSON
  in MySQL's canonical form, temporal types, warnings, MySQL error codes and
  messages, `information_schema`, `SHOW CREATE` in MySQL 8's form, stored
  procedures and functions, triggers, events, partitioning, generated
  columns, functional and invisible indexes, XA, `LOCK TABLES`, named
  locks, multi-database mode. Tested with the `mysql` client, mysqldump,
  a dozen ORMs and drivers, sysbench and some twenty applications compared
  table by table with MySQL 8.4.
- **Disk-paged storage.** Tables and indexes are B+trees of 4 KiB pages
  with checksums, a bounded buffer pool (`-cache`, now 32768 pages =
  128 MiB by default), a persistent free list, a rollback journal against
  torn writes and fuzzy checkpoints. Opening a database reads no table
  data.
- **Bounded memory.** Results stream to clients; large transactions,
  sorts, GROUP BY groups and derived UNIONs spill to scratch files; joins,
  GROUP BY, DISTINCT, derived tables and LOAD DATA read in batches;
  `-memory-limit` and cgroup limits are honored.
- **Row locks.** InnoDB-style lock waits, deadlock detection (1213), lock
  wait timeouts (1205), `FOR UPDATE` / `FOR SHARE` / `NOWAIT` / `SKIP
  LOCKED`, lock escalation and `START TRANSACTION WITH CONSISTENT SNAPSHOT`.
- **Protocol.** `caching_sha2_password`, automatic TLS, multi-statements,
  CALL result sets, `LOAD DATA LOCAL`, `COM_CHANGE_USER`, `KILL`, `SHOW
  PROCESSLIST`, cursors.
- **Replication** is row-based on disk databases.

The sections below list every change; read "Changed" before upgrading.

### Changed (behavior; may require application or configuration updates)

- Programs opened through the Go SDK (`sdk/go` `Open`) and the CLI now
  start from `engine.DefaultOptions()`: both built `engine.Options` from
  scratch, which left the job scheduler, automatic checkpoints and
  autovacuum off, so a disk database's WAL was checkpointed only by DDL
  and at close. The SDK's default `CacheSize` is the engine's 32768 pages
  (128 MiB) instead of 1024 (4 MiB).
- The Docker image no longer passes `-cache 1024` (a 4 MiB buffer pool for
  disk-paged tables); it uses the server's default of 32768 pages, and
  `COBALTDB_CACHE_SIZE` now takes effect.
- A deprecated flat `engine.Options` field (`CacheSize`, `PageSize`,
  `WALEnabled`, `MaxConnections`, `ConnectionTimeout`, `QueryTimeout`,
  `MaxStmtCacheSize`) set on `DefaultOptions()` takes effect: it was
  copied only into a nested field holding zero, and `DefaultOptions()`
  fills them all.
- `/transaction-metrics` and the Prometheus counters
  `cobaltdb_deadlocks_detected_total` / `cobaltdb_lock_timeouts_total`
  count row lock deadlocks and lock wait timeouts; they read the unused
  transaction manager's lock counters and stayed at 0.

- A derived UNION or UNION ALL without its own ORDER BY, LIMIT or OFFSET,
  read by an outer query a batch at a time (see below), passes its rows
  on as they are made: the left side's rows wait (in memory up to 32 MiB,
  then in a scratch file; `COBALTDB_UNION_SPILL_BYTES`) only until the
  right side's first rows settle text/number conversions, and UNION
  remembers the rows it passed by their keys, in memory up to the same
  budget and then in a scratch file, with a 64-bit hash per row in
  memory. Over 1M rows, SELECT COUNT(*) FROM (SELECT * FROM t UNION
  SELECT * FROM t) u peaks at 210 MB instead of 900 MB, the UNION ALL
  form at 158 MB instead of 937 MB, and a 1M-row UNION sent to a client
  at 218 MB instead of 688 MB (10.0 s instead of 8.9 s).
- A query over a derived table, or over a view evaluated as one, reads
  the derived rows a batch at a time instead of holding them when the
  outer query takes them row by row: only COUNT aggregates (the
  pagination count ORMs send, SELECT COUNT(*) FROM (SELECT ...) d), or no
  aggregates, GROUP BY, HAVING, DISTINCT, ORDER BY, windows or joins. A
  LIMIT stops the derived statement once met, and a large result goes to
  the client as it is made (through a scratch file, as join results do).
  Over 1M rows, SELECT COUNT(*) FROM (SELECT * FROM t WHERE k > 10) d
  peaks at 84 MB instead of 513 MB, SELECT COUNT(*) FROM (SELECT * FROM t
  ORDER BY c) d at 202 MB instead of 547 MB, and SELECT * FROM (SELECT
  id, c FROM t) d sent to a client at 86 MB instead of 584 MB. Rows past
  the LIMIT are no longer evaluated, so an error only they would raise
  is not raised. Derived set operations and grouped derived statements
  are still held.
- A GROUP BY whose groups spill to a scratch file (see below) with LIMIT
  and without DISTINCT keeps only the first LIMIT + OFFSET result rows
  (by ORDER BY, ties in group order) while its groups are merged, instead
  of every group's row. Over 1M rows, SELECT c, COUNT(*) FROM t GROUP BY
  c ORDER BY 2 DESC LIMIT 3 peaks at 129 MB instead of 510 MB (659 MB
  before groups spilled), and SELECT k, GROUP_CONCAT(id) FROM t GROUP BY
  k LIMIT 3 at 155 MB instead of 519 MB.

- A GROUP BY over a single table whose aggregates are COUNT, MIN, MAX,
  GROUP_CONCAT (without DISTINCT or ORDER BY) and SUM/AVG of an integer
  or DECIMAL column no longer holds every group in memory: past 32 MiB of
  group state (COBALTDB_GROUP_SPILL_BYTES) the groups are written, sorted
  by key, to a scratch file next to the database and merged at the end,
  so only the result rows are held. Over 1M rows with 1M distinct values,
  SELECT c, COUNT(*) FROM t GROUP BY c HAVING COUNT(*) > 1 peaks at
  131 MB instead of 731 MB, and queries returning every group about 30%
  lower (525 MB instead of 721 MB); such statements take longer (about
  4 s instead of 2.6 s for the same 1M groups). Results, value types and
  group order are those of the in-memory pass. In-memory databases, and
  aggregates whose partial states do not add up exactly (SUM/AVG of
  DOUBLE values or expressions, COUNT(DISTINCT ...)), keep the groups in
  memory as before.

- A single-table SELECT whose window functions are ROW_NUMBER, RANK and
  DENSE_RANK over one window of plain columns, without ORDER BY, DISTINCT
  or row-level security, sends its rows to MySQL clients as the window's
  sort passes them on: the rows and their window keys go through the
  external sort of streamed ORDER BY results (spilled to a scratch file
  past 32 MiB) and the ranks are counted on the way, instead of every row
  being held twice and sorted in memory. Over 1M rows, SELECT id,
  ROW_NUMBER() OVER (ORDER BY c) peaks at 199 MB instead of 831 MB (6.5 s
  instead of 8.8 s), and RANK() OVER (PARTITION BY k ORDER BY c) at 174 MB
  instead of 911 MB. Rows come in the window's order, as before;
  partitions whose keys compare equal without being equal (a date and its
  midnight date-time in one text column) now come in key order.
- In a cgroup with a memory limit (a container started with --memory, a
  Kubernetes limit, a systemd MemoryMax) the server sets its soft memory
  limit to 90% of the smallest limit of its cgroup and those above it
  (cgroup v2 memory.max, v1 memory.limit_in_bytes) unless -memory-limit,
  [server] memory_limit or GOMEMLIMIT sets one, and logs it; memory_limit
  = 0 (or -memory-limit 0) turns it off. The Go heap grows to about twice
  its live data between collections, so a 1M-group GROUP BY in a 550 MiB
  container was killed by the kernel; it now completes at 518 MB, and in
  a 700 MiB one SELECT DISTINCT over 1M values takes 5.0 s instead of
  11.4 s near the limit.
- DISTINCT, set operations, window partitions and row matching key rows
  by their values' bytes instead of their hex text, and a streamed GROUP
  BY keeps of each group's first row only the columns something reads
  instead of a row as wide as the table: SELECT DISTINCT c over 1M
  distinct 120-byte values peaks at 340 MB instead of 549 MB, a GROUP BY
  with 1M text groups at 655 MB instead of 769 MB, and on a 12-column
  table a 400K-group GROUP BY at 268 MB instead of 359 MB (and 25%
  faster). Text and numbers no longer share keys: DISTINCT kept one row
  of the text '5' and the number 35 (the hex text of '5' is 35).
  CHECKSUM TABLE values are unchanged.
- The server returns the memory a large statement left in its heap to
  the operating system once it is idle: every 10 s, when no garbage
  collection ran since the last check and the heap grew well past its
  size after the last return, it collects and frees (`-memory-return`,
  `[server] memory_return`, on by default; a busy server, which collects
  often, is left alone). After a 1M-group GROUP BY the RSS falls from
  907 MB to 194 MB within 20 s (it stayed at 937 MB until the runtime's
  two-minute collection, then 301 MB); an idle server opened on a 1M-row
  database settles at 172 MB instead of 311 MB.
- A large join result (no ORDER BY, DISTINCT, grouping or windows) is
  sent to MySQL clients while the join runs instead of being held whole:
  each batch of joined rows is projected and written to a scratch file,
  which goes to the client once the catalog lock is released (a slow
  client never holds back DDL). A join without WHERE or LIMIT skips the
  first-rows probe and reads once on a snapshot. 1M rows: `SELECT * FROM
  t LEFT JOIN t t2 ON t2.id = t.k + 1` 1.56 GB -> 93 MB peak (17.1 ->
  15.3 s); a hash join on an unindexed column 1.20 GB -> 680 MB (the
  hashed table stays in memory). Output is unchanged.
- A large top-level UNION ALL (no ORDER BY; LIMIT/OFFSET allowed) is
  sent to MySQL clients while it is read instead of being combined in
  memory first: each branch runs on one read snapshot of the tables, its
  rows converted as the combined result converts them. Results and
  column metadata are unchanged; unions whose column types depend on
  their values, and UNION DISTINCT/INTERSECT/EXCEPT, are combined as
  before. 1M + 1M rows: 1.77 GB -> 90 MB peak.
- Rebuilding a table's indexes (REINDEX, REPAIR TABLE, MODIFY of an
  indexed column, rollbacks of ALTER TABLE) merges the rebuilt entries,
  sorted, with the index instead of deleting every key and writing the
  entries one by one in row order: only keys that change are written, in
  sorted batches. 1M rows: REINDEX 36 -> 6.6 s (429 -> 300 MB peak);
  MODIFY k VARCHAR(20) of an indexed INT column 39 -> 17.7 s and 638 ->
  443 MB, with the undo buffers of DROP COLUMN and MODIFY no longer
  holding an empty version object per row (DROP COLUMN 678 -> 477 MB).
- ALTER TABLE DROP COLUMN, MODIFY/CHANGE (when values convert) and
  FIRST/AFTER no longer hold the table in memory twice: they write their
  rows 4,096 at a time while they scan, and their undo keeps only what
  the rewrite loses (DROP COLUMN each row's key and dropped value, MODIFY
  the old values of the column and the generated columns reading it; a
  moved column's undo moves the values back and keeps nothing). A
  failure during the scan puts the written rows back. 1M rows, peak RSS:
  DROP COLUMN 1.46 GB -> 678 MB, MODIFY k VARCHAR(20) of an INT 1.59 GB
  -> 638 MB, MODIFY ... FIRST 1.57 GB -> 137 MB.
- ALTER TABLE ADD COLUMN on a large table no longer holds the table in
  memory twice: the backfill writes its rows 4,096 at a time while it
  scans, and its undo (ALTER TABLE runs in a transaction) strips the
  column from the rows instead of keeping a copy of every old row. 1M
  rows: 1.54 GB -> 404 MB peak, 15.3 -> 13.4 s.
- A transaction spilling its buffered writes to disk encodes and writes
  them 4,096 at a time instead of all at once, which held two more copies
  of the 64 MiB being spilled. 1M rows, peak RSS: `UPDATE t SET c =
  CONCAT('u', id)` 719 -> 482 MB, `DELETE FROM t WHERE id % 2 = 0` 600 ->
  456 MB, `INSERT INTO t3 SELECT * FROM t` 584 -> 429 MB.
- A large UPDATE or DELETE no longer keeps a read record per row in
  memory until COMMIT: the row's read (a signature COMMIT checks) rides
  on the row's buffered write and spills to disk with it. 1M-row table:
  `UPDATE t SET c = CONCAT('u', id)` 833 -> 689 MB peak and 22 -> 18 s;
  `DELETE FROM t WHERE id % 2 = 0` 754 -> 605 MB. The live heap of such
  statements is now bounded by the transaction's in-memory write budget
  instead of growing with the rows changed.
- A commit of 2,048 or more writes locks every version shard of the
  transaction manager instead of collecting the ones its keys fall in,
  which read all its writes once more (from the spill files for a large
  transaction).
- An UPDATE no longer rewrites index entries that do not change: it
  used to delete and re-insert the row's entry in every index of the
  table, also when neither the indexed values nor the primary key
  changed (two buffered index writes per row and index, spilled, sorted
  and applied at COMMIT; two undo entries per row and index on the direct
  path). Like InnoDB, such an UPDATE no longer locks the row's unchanged
  unique key values. 1M-row table with one secondary index: `UPDATE t SET
  c = CONCAT('u', id)` 25.4 -> 19.3 s.
- A streamed GROUP BY keeps a group's text value once: the group's first
  row takes the value's bytes from the group's key instead of a copy.
  `SELECT c, COUNT(*) FROM t GROUP BY c` over 1M distinct CHAR(120)
  values: 885 -> 757 MB peak.
- A large DELETE writes its row deletions in chunks of 4,096 while it
  scans, under the conditions chunked UPDATEs have (no DELETE triggers,
  RETURNING, ORDER BY, partitioning, subqueries, stored functions or
  row-level security) and when no foreign key references the table. 1M-row
  table: `DELETE FROM t WHERE id % 2 = 0` 1.41 GB -> 742 MB peak.
- A large UPDATE writes its rows in chunks of 4,096 while it scans
  instead of collecting every matched row first, when nothing it
  evaluates per row can read what it writes: no triggers, RETURNING,
  ORDER BY, partitioning, subqueries, stored functions or row-level
  security, and no changed column (SET, generated or ON UPDATE) in a
  primary key, unique key or foreign key. A failing row still undoes the
  whole statement. 1M-row table: `UPDATE t SET k = k + 1 WHERE id <
  500000` 1.37 GB -> 706 MB peak; `UPDATE t SET c = CONCAT('u', id)`
  (every row) 2.66 GB -> 868 MB and 39 -> 26 s.
- Large UPDATE and DELETE statements are faster and use less memory:
  COMMIT checks a large read set in key order, a chunk of keys per tree
  read at once, instead of one random lookup per row; the rows an UPDATE
  or DELETE changes are copied for ON DELETE/UPDATE SET DEFAULT checks
  only when such a foreign key references the table; and the rows they
  keep are decoded from their own bytes, so the scan's value blocks
  (and the rows around them) are not held. 1M-row table: `DELETE ...
  WHERE id % 2 = 0` 21.2 -> 16.2 s, 1.93 -> 1.33 GB; `UPDATE t SET k =
  k + 1 WHERE id < 500000` 1.53 -> 1.37 GB.
- UNION (distinct) in a derived table or CTE uses less memory: the right
  side, when it is a single SELECT, is read a batch at a time into the
  result instead of held whole, and duplicates are found through 64-bit
  hashes of the rows' keys instead of a key string per row. 1M rows,
  `SELECT COUNT(*) FROM (SELECT * FROM t UNION SELECT * FROM t) u`:
  2.9 GB -> 1.08 GB. A top-level UNION finds duplicates through hashes
  too and no longer copies both sides into one slice first: `SELECT *
  FROM t UNION SELECT * FROM t` 2.37 -> 1.96 GB.
- New server setting `-memory-limit` / `[server] memory_limit` (e.g.
  `2G`, `512M`, at least 64M): the Go runtime's soft memory limit. The
  server's heap grows to about twice its live data between collections;
  near the limit the collector runs more often (trading CPU for memory)
  and no query is failed by it. 1M rows, 512M: `GROUP BY c` 887 -> 593 MB
  peak RSS (2.7 -> 4.2 s), `ROW_NUMBER() OVER (ORDER BY c)` 843 -> 560
  MB. Default: none (GOMEMLIMIT still applies).
- A single-table SELECT with window functions keeps, for each row, only
  the columns the statement names (copied out of the scan's buffers,
  which are reused) instead of the decoded row and a full copy of it:
  `ROW_NUMBER() OVER (ORDER BY c)` over 1M rows 916 -> 863 MB peak RSS,
  live heap ~330 MB.
- GROUP BY with many groups uses less memory: a group's accumulators keep
  SUM/AVG, DISTINCT and GROUP_CONCAT state behind pointers (a COUNT(*)
  group took 136 bytes of accumulator), a single accumulator is allocated
  with its group, the groups' first rows are no longer also kept as
  one-row groups unless groups are sorted by key, and each group's state
  is released once its result row is made. 1M groups (`GROUP BY c`):
  1.23 GB -> 905 MB, 3.8 -> 3.0 s.
- `x IN (SELECT ...)` and `NOT IN` over a large subquery use less memory:
  an all-integer result is held as a set of integers (the keyed index of
  every value is built only when another type is looked up), and a scan
  whose result is not the whole row (`SELECT id` of a wide table, in
  subqueries, derived tables and other materialized reads) keeps only its
  own values instead of every decoded row. 1M rows: `IN (SELECT id ...)`
  695 -> 270 MB, `NOT IN (SELECT k ...)` 597 -> 188 MB.
- A single-table SELECT with ORDER BY whose result is streamed to a MySQL
  client (more than 4,096 rows) sorts its rows on the way: up to 32 MiB
  of rows are held, sorted and written as a run to a scratch file next to
  the database file (`COBALTDB_SORT_SPILL_BYTES`), and the runs are
  merged while rows are sent; a page of more than 65,536 rows (LIMIT +
  OFFSET) takes the same path instead of the top-N heap. 1M rows:
  `ORDER BY c` 755 -> 198 MB (4.4 -> 3.7 s), `ORDER BY k, id LIMIT 3
  OFFSET 900000` 699 -> 191 MB. Results are unchanged (ties in scan
  order).
- Large transactions that spill to disk are faster: the Bloom filter of
  spilled keys keeps each part's key range (a load in key order never
  descends the spill index) and 16 bits a key (false positives under
  0.1% a part, from ~1%), and evicting a dirty page writes the dirty
  pages of the LRU tail with it, pages of consecutive IDs in one write,
  on scratch files and plain database files. A 1M-row INSERT ... SELECT:
  ~19.7 -> ~17.7 s, peak RSS ~620 -> ~590 MB.
- Joins with a table no index serves use less memory and time: the rows
  kept of such a table hold only the columns the statement reads, its
  hash table is built once for all batches of main rows (keyed by 64-bit
  hashes, chained per row) instead of once per batch, and a batch whose
  rows meet many rows each is joined in parts of about 65,536 joined
  rows. 1,000 x 1,000,000 rows on an expression: 890 -> 418 MB; a
  1M-row table joined to 100,000 of its own rows: 26.8 -> 3.4 s; a join
  giving 10M rows to COUNT(*): 1.8 GB -> 441 MB.
- A join whose ON equality compares an expression of the joined table
  with one of the left tables (`t.id % 1000 = t2.id`) is a hash join
  instead of a nested loop: 598 s -> 2.6 s for 1,000 x 1,000,000 rows.
- A transaction whose writes spilled to disk checks new keys against a
  Bloom filter of its spilled keys before searching the spill index: a
  1M-row INSERT ... SELECT takes ~18 s instead of ~19.5 s.
- Index and primary-key candidate rows are read from a paged tree a chunk
  at a time through a leaf cursor (`BTree.GetMany`), one descent per leaf
  instead of one per key: sysbench oltp_read_only (4 x 250,000 rows,
  8 threads) 477-561 -> 642 tps.
- Faster bulk loads: the buffer pool's eviction looks for a clean page in
  at most 128 pages of its LRU tail (a quarter of the pool, 1,024 pages
  of a 16 MiB pool, was scanned per eviction while a load left every page
  dirty), and LOAD DATA's parser copies runs of plain bytes at once.
  1M row LOAD DATA 23.8 s -> 19.8 s, 1M row INSERT ... SELECT 21.7 s ->
  20 s; sysbench oltp_read_write is unchanged.
- A paged tree's PutBatch writes runs of keys that fall in one leaf
  without descending from the root for each (a leaf cursor bounded by the
  separator right of it), and a spill writes its sorted batches through
  it: 1M row LOAD DATA 27 s -> 23.8 s, 1M row INSERT ... SELECT 23.8 s ->
  21.7 s.
- The transaction manager's version maps are made anew once pruning leaves
  them under a quarter of a peak of 256 entries per shard (it waited for
  4,096, which a 1M row load spread over 256 shards never reached): after
  sysbench's 1M row prepare and 2 minutes of oltp_read_write the server's
  live heap was 256 MB, now 156 MB (RSS 575 -> 349 MB), most of it the
  128 MiB buffer pool.
- A disk database's spilled transactions write a scratch file next to the
  database file (`<db>.spill-<pid>-<n>`, with its own 16 MiB buffer pool),
  removed when the transaction ends and, after a crash, on the next open,
  instead of pages of the database file: a 3M row LOAD DATA left a 3.5 GB
  database file for 1.1 GB of data, now 1.1 GB. In-memory databases spill
  into their own pool as before.
- INSERT ... SELECT inserts its query's rows as they are read when the
  query reads neither the target table nor views of it and the target has
  no triggers (and the INSERT no RETURNING): a 1M row copy peaked at
  1.35 GB, now 515 MB. Queries whose shape needs their whole result
  (ORDER BY, DISTINCT, grouping, joins, subqueries) and copies from the
  target itself read to the end first, as before (MySQL reads a source
  that is the target into a temporary table first). The full read now
  holds the catalog lock for reading, as other SELECTs do.
- LOAD DATA streams its input instead of reading the file whole: LOCAL
  INFILE content is piped to the parser as the client's packets arrive,
  and server files are read as the rows are loaded, so a file is no longer
  limited to 1 GiB nor held in memory. A 3M row (589 MB) LOAD DATA LOCAL
  now peaks at 458 MB of RSS (1M rows took ~4 GB before the paged trees
  and transaction spilling).
- MySQL statements no longer have a fixed 30 s deadline: any longer
  LOAD DATA, ALTER TABLE, CREATE INDEX, bulk UPDATE or dump failed with
  error 3024. As in MySQL, statements run until they finish
  (max_execution_time still bounds SELECTs; KILL QUERY cancels). The
  server's statement timeout is now none by default (`-query-timeout`,
  `[server] query_timeout` set one); the embedded engine keeps its 60 s
  default for calls without a deadline, and `ConnectionPool.QueryTimeout`
  accepts a negative value for none.
- Transactions are no longer limited by memory: once the writes a
  transaction buffers pass 64 MiB, they spill into private paged trees of
  the database file (logged per position, indexed per key, with their own
  index overlay), and COMMIT applies them tree by tree a chunk at a time.
  A LOAD DATA, INSERT ... SELECT, UPDATE or DELETE of any size now runs as
  one transaction, as in MySQL; `MaxTransactionWriteBytes` (512 MiB by
  default) bounds the writes held in memory, which only a transaction
  that cannot spill (keys near the 64 KiB key limit, or in-memory trees)
  still reaches. A crash leaves the spilled trees to be freed on the next
  open. Statement and savepoint rollbacks reach into spilled writes.
- Freeing a page no longer fails when a flush happens to be writing it
  (the flush pins it for the write): `FreePage` waits for the pin, up to
  about two seconds. A paged tree's merge or a dropped scratch tree could
  fail a statement with "free page N is pinned".
- The transaction manager no longer keeps its own map of the versions a
  transaction read: they are kept with the catalog's read signatures and
  validated at COMMIT from there. A 500,000 row UPDATE inside a
  transaction held 539 MB before COMMIT, now 497 MB.
- A transaction keeps a 64-bit signature of each row it read for COMMIT's
  validation instead of a copy of the row, and rows encoded on their own
  (UPDATE, DELETE tombstones) are sized for their values instead of up to
  twice their length. A 500,000 row UPDATE inside a transaction held
  788 MB before COMMIT, now 539 MB (1.17 GB before this series).
- The transaction manager no longer keeps its own copy of a transaction's
  writes: COMMIT logs and publishes the catalog's pending writes directly
  (UPDATE and DELETE copied every row value into it). Before COMMIT, a
  500,000 row INSERT ... SELECT inside a transaction held 388 MB, now
  321 MB; a 500,000 row UPDATE 1.17 GB before this series, now 788 MB.
- Memory left behind by a large transaction is given back: the
  transaction manager no longer publishes the conflict versions of a
  commit of 4,096 or more writes while no other transaction is active
  (they could only be pruned unread), its version maps are made anew once
  pruning leaves few entries, and emptied row lock shards drop their maps
  sooner. After a 1M row INSERT ... SELECT the idle heap was 157 MB, now
  39 MB; the statement peaked at 3.2 GB before this series of changes,
  now 2.1 GB.
- A buffered INSERT notes that its key was absent on its pending write
  instead of adding a read record (and a transaction-manager read
  version) per row; COMMIT validates those keys as before. A 500,000 row
  INSERT ... SELECT inside a transaction held 512 MB before COMMIT, now
  388 MB (one-row INSERTs: ~780 -> ~600 bytes per buffered row).
- Row lock escalation: a transaction that writes more than 65,536 rows of
  one table (or values of one unique index) locks it whole and stops
  keeping a lock per row, so lock memory no longer grows with the
  transaction (a 500,000 row INSERT ... SELECT held 141 MB of row locks
  until COMMIT; the transaction's heap went from 606 MB to 512 MB).
  Behavior change: while such a transaction is open, other transactions'
  writes and locking reads (FOR UPDATE / FOR SHARE) of any row of that
  table wait for it, through the usual wait graph (deadlocks are 1213,
  timeouts 1205). Plain reads are not affected. InnoDB keeps every row
  lock; transactions under the threshold behave as before.
- A transaction's buffered writes take less memory: the per-tree maps of
  each key's latest write hold its position in the write list instead of a
  copy of the write. A 500,000 row INSERT ... SELECT inside a transaction
  held 687 MB before COMMIT, now 606 MB.
- A single-table `SELECT DISTINCT` without ORDER BY or window functions
  drops repeated rows while the table is read instead of after collecting
  every row; LIMIT/OFFSET stop the read once they have their distinct
  rows, and over the MySQL protocol the rows stream with only their keys
  held. On 1M rows: `SELECT DISTINCT c FROM t LIMIT 10` 1 GB / 2.3 s ->
  81 MB / 0.5 s, `SELECT DISTINCT k FROM t` (632,378 values) 667 MB ->
  157 MB; results are unchanged (the first row of each value is kept,
  case-insensitive columns folded as before). With row-level security the
  pass after the scan stays.
- Large results of prepared statements (COM_STMT_EXECUTE without a
  cursor) stream like text-protocol results: a 1M row
  `SELECT * FROM t WHERE id >= ?` peaked at 820 MB, now 83 MB, with
  identical rows and column types. Binary rows are written in their
  columns' fixed forms, so such a result streams only when the first
  4,096 rows type every integer, floating-point and temporal column by its
  declared type; a result typed by its values is collected and sent whole
  as before. A later value its column's binary type cannot carry (an INT
  column holding a value past 32 bits, which MySQL cannot store) ends the
  streamed result with an error instead of being sent truncated.
- Large SELECT results are sent to MySQL clients while they are read
  instead of being held whole: `SELECT * FROM t` over 1M rows peaked at
  881 MB, now 83 MB, and `mysqldump --single-transaction` of the table at
  835 MB, now 83 MB (identical dump). A single-table SELECT over the text
  protocol whose rows need nothing after the scan but OFFSET and LIMIT (no
  ORDER BY, DISTINCT, grouping, windows, subqueries, RLS, SQL_CALC_FOUND_ROWS
  or sql_select_limit) first runs as before while its rows are collected;
  past 4096 rows it runs again on a read snapshot of its tables (or the
  transaction's snapshot) and its rows go to the client as they are read,
  the column metadata worked out from the first 4096 rows. Results of up to
  4096 rows are unchanged. An error after rows were sent ends the result
  set with the error packet, as MySQL does. Prepared statements (binary
  protocol) and the embedded API still return whole results.
- Reads through a tree snapshot no longer copy a paged table: a
  transaction started WITH CONSISTENT SNAPSHOT (mysqldump
  --single-transaction) and reads rerun on a snapshot after a concurrent
  commit copied every row of the scanned range first (a COUNT over 1M rows
  peaked at 736 MB, now 93 MB). Snapshot scans of paged trees read a batch
  at a time (`pagedSnapshotIterator`), replacing values written after the
  snapshot and adding keys deleted since.
- Large transactions need less memory at COMMIT and in INSERT ... SELECT:
  the commit's batch maps keyed by tree name were sized for the number of
  writes (~100 MB each per 1M rows), a paged tree's batch write copied every
  key and value it then did not use, the WAL records of a commit past 4096
  writes are now formatted and written in 1 MiB chunks under the WAL lock
  (`WAL.AppendStreamDeferred`) instead of being built and formatted whole,
  and INSERT ... SELECT converts the query's rows to value rows as it
  inserts them, dropping each, instead of holding both forms. A 1M row
  INSERT ... SELECT peaked at 4.2 GB, now 3.2 GB.
- Streaming GROUP BY (single tables and joins) also folds DISTINCT
  aggregates (COUNT/SUM/AVG(DISTINCT ...), keeping each group's set of
  values met) and GROUP_CONCAT without DISTINCT or ORDER BY (keeping its
  strings, and none past the part that passes group_concat_max_len):
  `SELECT COUNT(DISTINCT k) FROM t` over 1M rows went from 905 MB / 3.0 s
  to 167 MB / 1.4 s and a grouped GROUP_CONCAT from 836 MB to 94 MB, with
  the full pass's results and 1260 warnings.
- A single-table `SELECT ... ORDER BY ... LIMIT n [OFFSET m]` keeps only
  the best n + m rows while scanning (a heap ordered like the final sort,
  ties by scan position; `catalog_order_topn.go`) instead of holding and
  sorting every row: `SELECT * FROM t ORDER BY c LIMIT 5` over 1M rows went
  from 540 MB / 6.1 s to 81 MB / 1.2 s, and a DESC page served by a
  backward index read from 569 MB to 85 MB. Rows and tie order are those of
  the full sort; DISTINCT, window functions and RLS keep it. `LIMIT`
  without ORDER BY sizes its scan buffers for the rows it returns instead
  of the table, and the scan's string buffer no longer overflows when rows
  appear while a paged table is scanned.
- Grouped joins whose aggregates are plain COUNT/SUM/AVG/MIN/MAX fold
  each batch of joined rows into per-group accumulators instead of holding
  every joined row before grouping (`catalog_join_group_stream.go`): a
  GROUP BY over a 1M-row join peaked at 791 MB and now at 89 MB (and runs
  faster). Results, group order and float sums are those of the full pass;
  DISTINCT, FILTER, ORDER BY inside aggregates, GROUP_CONCAT, windows and
  RIGHT/FULL joins keep the full pass.
- Joins read a plain main table 4096 rows at a time and run each batch
  through the joins and the WHERE, keeping only the joined rows that pass,
  so the main table is no longer held: an unindexed join of a 1M row table
  with a 1000 row table went from 703 MB to 86 MB RSS and from 1.9 s to
  1.3 s. A joined table no index serves is read once for all batches; an
  index lookup runs per batch, so indexed joins also serve main tables of
  more than 20,000 rows. Without ORDER BY, DISTINCT, windows or grouping
  the read stops once LIMIT + OFFSET rows joined. Row order is that of the
  single pass (`catalog.SetJoinBatching(false)` turns it off). RIGHT and
  FULL joins, AS OF and main tables that are derived, views, CTEs,
  partitioned or foreign keep the single pass, and a GROUP BY over a join
  still holds the joined rows.
- Joins screen each table while reading it by the conditions over that
  table alone (WHERE conjuncts over the main table or an inner-joined
  table, ON conjuncts over a joined table), as MySQL attaches them to the
  table, so rows they rule out are never held: an unindexed join of a 1M
  row table with `WHERE t.k < 5000` went from 961 MB to 84 MB RSS, and a
  nested-loop join that timed out after 30 s with 929 MB now takes 4 s and
  132 MB. Joined tables are read in key order a batch at a time instead of
  through a copy of every row. The screen is quiet: a row whose condition
  raises an error or a warning is kept, and the WHERE and ON still run on
  the joined rows, so results, row order and warnings are unchanged
  (`catalog.SetJoinPushdown(false)` turns it off). Joins without such
  conditions still hold their tables.
- GROUP BY streams when every select item is a plain COUNT/SUM/AVG/MIN/MAX
  (no DISTINCT, FILTER or ORDER BY inside) or a value of the group's first
  row: the table is read in key order 8192 rows at a time, each batch
  grouped as before and folded into one accumulator per group, so memory
  follows the number of groups instead of the table (1M rows, 16 MiB pool:
  `GROUP BY LEFT(c,1)` 950 MB -> 95 MB RSS; 632K groups 978 MB -> 541 MB).
  Results, row order and float sums are those of the full pass
  (`catalog.SetGroupStreaming(false)` turns it off). Aggregate argument
  conversion warnings now come row by row, as MySQL evaluates them.
- Scans of paged trees stream: `Scan` reads a range a batch at a time
  instead of copying it, and single-table SELECTs no longer copy their
  table for statement consistency (the read is version-checked and rerun on
  a snapshot when a commit interferes). A grouped aggregate whose WHERE has
  no subquery, variable assignment or side-effecting function filters rows
  while it reads the table instead of first holding all of them. Measured
  on 1M rows with a 16 MiB pool: an unindexed `WHERE c LIKE 'abc%'` scan
  went from 738 MB to 82 MB RSS, a selective GROUP BY from 952 MB to
  118 MB. (A GROUP BY over most of a table still holds its rows; joins
  still read their tables whole.)
- Paged trees fill their pages when keys arrive in order (an append to the
  rightmost leaf splits off only the new entry): a sequentially loaded
  table took twice the disk of the in-memory format, now about the same
  (1M rows: 373 MB vs 343 MB). An open no longer reads the tables: the
  tombstone count autovacuum uses runs in the background, a batch at a
  time and without the catalog lock (1M rows: open 0.24 s and 82 MB RSS
  with paged trees, 2.2 s and 1.5 GB before). Storage faults are counted
  per buffer pool, so one database's errors cannot fail another's
  statements in the same process.
- **Tables and indexes are stored as paged B+trees on disk by default**
  (docs/PAGED_STORAGE_PLAN.md, phase 4). Memory use is the buffer pool
  (`-cache`, default 128 MiB) plus per-statement working memory instead of
  the whole database; opening a database reads no table data; a checkpoint
  writes the changed pages instead of whole trees, and the ~4 GiB per-tree
  limit is gone. Existing databases are converted in place when they open
  (each tree keeps its root page ID; the conversion is undone by the
  rollback journal if the process dies before the next checkpoint, and
  redone by the next open), and get the tree registry and persistent free
  list. `COBALTDB_PAGED_TREES=0` keeps the in-memory implementation for
  now. A database whose free list went stale (legacy trees created with
  paged trees off) drops it and walks its trees once.
- The buffer pool defaults to 32768 pages (128 MiB, InnoDB's default; was
  1024 pages = 4 MiB): `-cache` / `[storage] cache_size` / `CacheSize`. With
  in-memory trees the pool fills only as far as flushes use it.
- Paged storage engine, phase 3 (with `COBALTDB_PAGED_TREES=1`): a new
  database keeps a registry of its paged trees (meta page `RegistryID`) and
  every checkpoint writes the free page list into the image (meta page
  `FreeListID`, a chain of free-list pages), so an open reads the list and
  frees only the trees the catalog no longer references (dropped tables and
  indexes, temporary tables, failed DDL) instead of walking every tree. A
  database without a WAL writes the list when it closes. Foreign-table scans
  materialize into a transient in-memory tree that takes no page.
- Paged storage engine, phase 1-2 (opt-in, `COBALTDB_PAGED_TREES=1`;
  docs/PAGED_STORAGE_PLAN.md): tables and indexes can be kept as B+trees of
  4 KiB pages in the buffer pool instead of fully in memory. Opening such a
  database reads no table data, reads and writes touch only the pages they
  need, ordered ranges walk the tree, and a full unordered scan holds one
  batch of entries at a time. The whole test suite (catalog, engine,
  integration) passes in this mode; it becomes the default once migration
  of existing databases, the free list and the buffer pool size option land.
  With it: pages that carry the new checksum flag are verified on every read
  (`storage.ErrPageChecksum`), a statement during which a page could not be
  read or written fails with that error instead of returning a result that
  silently lacks rows, checkpoints hold multi-page updates back while they
  write a consistent image, and the buffer pool grows past its capacity
  while a hot backup suspends dirty-page writes (writes used to fail with
  "buffer pool is full").
- JSON values written to integer, DOUBLE and DECIMAL columns follow MySQL:
  numbers as they are, true/false as 1/0, a JSON string by its number when it
  is exactly one, and anything else (other text, null, arrays, objects)
  MySQL's 3156 "Invalid JSON value for CAST to INTEGER" (DOUBLE, DECIMAL)
  naming the JSON expression. `CAST('false' AS JSON)` into an INT stored
  nothing (1366), and arrays failed with an error naming Go types. JSON text
  expressions (CAST AS JSON, JSON_OBJECT, ...) written to DATE/TIME columns
  follow the same rules as extractions.
- A qualified column takes the JSON operators: `t.doc->'$.k'` and
  `t.doc->>'$.k'` (also after a keyword-named or backquoted table) were a
  syntax error (1064) in SELECT, WHERE, UPDATE ... SET and DELETE; only an
  unqualified column worked.
- An extracted JSON value written to a DATE, DATETIME, TIMESTAMP or TIME
  column follows MySQL: a JSON string stores its text (`INSERT ... SELECT
  doc->'$.created_at'` into a DATETIME was refused with 1292 because the
  quoted JSON text was written), and a JSON number, boolean, null, array or
  object is MySQL's 3156 "Invalid JSON value for CAST to
  DATE/TIME/DATETIME/TIMESTAMP" (the error of a strict data change, a
  warning and NULL otherwise); a JSON number into a DATE was stored as a date
  number.
- Integer literals from 9223372036854775808 to 18446744073709551615 are
  BIGINT UNSIGNED, as in MySQL (they were DECIMAL in result metadata and in
  CREATE TABLE ... AS SELECT); larger ones stay DECIMAL. Arithmetic over
  DATE/DATETIME/TIMESTAMP/TIME/YEAR columns has MySQL's types also when no
  row is read (prepared statement metadata, CREATE TABLE ... AS SELECT over
  an empty table): `d + 0` is int, `t + 0` bigint, `y + 0` int unsigned,
  `d + 1.5` DECIMAL(10,1), and `-s` of a text column DOUBLE; they were TEXT.
- Date and time functions warn when they read a date-time string up to
  junk, as MySQL does: `YEAR('2024-01-01x')` gives 1292 "Truncated incorrect
  date value: '2024-01-01x'" ("datetime value" when the part read has a time,
  "time value" for HOUR/MINUTE/TIME...), so a strict INSERT of
  `DATE('2024-01-01x')` fails instead of storing 2024-01-01. A trailing time
  zone offset (`+01:00`) is not junk. `DATE_ADD('2024-01-01x', INTERVAL 1
  DAY)` is the DATE `2024-01-02` (was `2024-01-02 00:00:00`), and
  `UNIX_TIMESTAMP('x')` warns "Incorrect datetime value".
- TIME(), TIMEDIFF() and MAKETIME() show MySQL's fractional digits for
  number arguments: a DECIMAL's scale (TIME(d) of a DECIMAL(6,2) 3.5 is
  `00:00:03.50`, was `00:00:03.5`), six for a DOUBLE (`TIME(3.5e0)` is
  `00:00:03.500000`) and for a string second of MAKETIME, and a string in
  number form keeps its digits (`TIME('1.50')`). MAKETIME rounds its seconds
  to microseconds instead of truncating. `CAST(x AS DOUBLE)` counts as a
  DOUBLE: `ROUND(CAST(2.5 AS DOUBLE))` is 2 (half to even), and
  `CAST(0.1 AS DOUBLE) + CAST(0.2 AS DOUBLE)` is 0.30000000000000004. A time
  string read up to junk (`HOUR('10:30x')`) warns 1292 "Truncated incorrect
  time value", which strict data changes turn into an error, as in MySQL.
- Functions and operators stop reading their arguments at a NULL one where
  MySQL does: CONCAT, REPLACE, LPAD/RPAD, INSERT, SUBSTRING_INDEX, LEFT/RIGHT/
  SUBSTRING, DATE_FORMAT, TIMEDIFF, TIMESTAMPDIFF, FIELD (0), NULLIF, the
  bit operators, BETWEEN, LIKE, `d + INTERVAL n unit` and others return at
  once, so a later argument raises no warning and no strict data-change error
  (`UPDATE t SET s = CONCAT(nullable, CAST(x AS SIGNED))` no longer fails with
  1292 on rows where the column is NULL, and `CONCAT(NULL, ~0 + 1)` is NULL,
  not 1690). Functions that read every argument in MySQL (ROUND, REPEAT,
  DATEDIFF, IN lists, DIV, + - * %) are unchanged.
- The results of MySQL's formatting and hashing functions (HEX, MD5,
  SHA1/SHA2, TO_BASE64, CONV, BIN, OCT, FORMAT, DATE_FORMAT, TIME_FORMAT,
  MONTHNAME, DAYNAME, INET_NTOA, ...), CAST AS CHAR and strings built from
  numbers (`CONCAT(n)` of an INT column) have the connection's collation,
  as in MySQL: under a case-insensitive connection `HEX(b) =
  LOWER(HEX(b))`, `MD5(x) = 'ABC...'` and `MONTHNAME(d) = 'JANUARY'` hold,
  even over a utf8mb4_bin column (they compared byte-wise). COLLATION()
  reports them so, and MySQL's system functions (UUID(), DATABASE(),
  USER()) as utf8mb3_general_ci and binary and temporal results as
  binary; COERCIBILITY() follows.
- `CAST(text AS DECIMAL)` warns "Truncated incorrect DECIMAL value: ' x'"
  with the text as given, as MySQL does (it said DOUBLE and trimmed the
  text; the DOUBLE warning keeps the text as given too), which is the
  error of a strict data change. CAST of a column reads the value as
  MySQL's column does: a TEXT/BLOB value cast AS DECIMAL with text after
  its number is read quietly, one with no number is 1366 "Incorrect
  DECIMAL value: '0' for column '' at row -1" (CHAR/VARCHAR add the
  1292), and CAST AS DOUBLE of a TEXT/BLOB column, or of a VARCHAR value
  MySQL's length check misses, is quiet: `UPDATE t ... WHERE CAST(body AS
  DOUBLE) = 0` over a TEXT 'x' failed with 1292 where MySQL updates it.
- Strict-mode conversion errors follow MySQL's exceptions: TEXT and BLOB
  columns read as numbers without a warning (`DELETE FROM t WHERE body =
  0` over a TEXT 'abc' deletes it, as in MySQL), as do VARCHAR values
  MySQL's length check misses ('ab' or '5xy' in a VARCHAR(10)), and the
  rows an UPDATE/DELETE ... ORDER BY ... LIMIT picks and the WITH query
  of an INSERT are read under the statement's strictness. The 1292 text
  keeps the value's leading spaces.
- An integer parameter given text that is not an integer (LEFT('abc',
  '2x'), REPEAT('a', '1.5'), ROUND(x, '2z'), ELT('2x', ...)) warns with
  MySQL's 1292 "Truncated incorrect INTEGER value", and a strict data
  change fails with it.
- Date and time functions that cannot read their argument (YEAR('abc'),
  DATE('2024-13-01'), HOUR('x'), DATEDIFF('2024-02-30', ...),
  STR_TO_DATE with a non-matching value) warn as MySQL does (1292
  "Incorrect datetime value", "Truncated incorrect time value", 1411),
  and a strict data change fails with that error instead of storing NULL.
  A comparison whose left operand is NULL no longer evaluates its right
  operand, as MySQL's comparators do (so `d = DATE('x')` over a NULL d
  raises nothing).
- In strict mode (the default), a data change fails with MySQL's 1292 on
  a string-to-number conversion that loses text: `DELETE FROM t WHERE s =
  0` or `UPDATE t SET y = s + 1` over a row holding 'abc', IN/BETWEEN of
  numbers against such a column, CAST('5z' AS SIGNED) or '3x' + 1 in
  VALUES, and the SELECT of INSERT ... SELECT. These were warnings, so
  the DELETE removed the 'abc' row ('abc' reads as 0) where MySQL refuses
  the statement; the statement is now undone, inside a transaction too.
  INSERT/UPDATE/DELETE IGNORE, sessions without STRICT_TRANS_TABLES and
  queries keep the warning. DECIMAL columns note rounded values (note
  1265, as MySQL), and a non-strict write of '2.25abc' to a DECIMAL
  column gives MySQL's notes instead of warning 1366.
- Table definitions keep DATABASE(), CURRENT_USER(), CONNECTION_ID(),
  LAST_INSERT_ID() and @variables as written: CREATE TABLE (without AS
  SELECT), ALTER TABLE and CREATE INDEX were parsed with the session's
  values substituted, so DEFAULT (database()) was stored as the creating
  session's database name, and CHECK constraints, generated columns and
  DEFAULTs that MySQL refuses (3814, 3763, 3770, 3772) were accepted with
  the value frozen in. DEFAULT (expr) now also refuses LAST_INSERT_ID(),
  FOUND_ROWS(), ROW_COUNT(), VERSION(), SLEEP(), BENCHMARK(), LOAD_FILE()
  and the named-lock functions (3770), as MySQL does; NOW(), RAND(),
  UUID(), USER() and DATABASE() stay allowed. A functional key part MySQL
  refuses is 3758 naming the index (it was 3763 naming a hidden column,
  and 1105 inside CREATE TABLE).
- SET NAMES cs sets @@collation_connection to cs's default collation as
  MySQL does (utf8/utf8mb3: utf8mb3_general_ci, latin1:
  latin1_swedish_ci, ascii: ascii_general_ci, binary: binary; utf8mb4
  keeps the server's), utf8 is reported as utf8mb3 (also utf8_x
  collations as utf8mb3_x), and COLLATION()/CHARSET() of a string literal
  read the connection's collation. SET NAMES binary left literal
  comparisons case-insensitive, and COLLATION('x') always gave the
  server's collation.
- A view keeps DATABASE()/SCHEMA(), CURRENT_USER(), USER() and
  CONNECTION_ID() as calls, evaluated for the session reading it: they
  were replaced by the creating session's values (SHOW CREATE VIEW printed
  'shop' and 6, and every reader got them). A view whose SELECT names a
  user or system variable (@x, @@sql_mode, @r := ...) or a placeholder is
  refused with MySQL's 1351; it was stored with the variable's value. The
  results of these functions and of LAST_INSERT_ID(), ROW_COUNT(),
  FOUND_ROWS() and VERSION() have MySQL's types (DATABASE() VARCHAR(64)
  and nullable, CURRENT_USER() VARCHAR(288), CONNECTION_ID() BIGINT
  UNSIGNED) in CREATE TABLE ... AS SELECT and result metadata, and an
  empty string literal is VARCHAR(0) there (it was text).
- Result and CREATE TABLE ... AS SELECT types follow MySQL for CAST(x AS
  CHAR[(n)]) (VARCHAR of n or of x's display length; it was text), string
  functions of ENUM/SET columns (their longest member, or all members for
  a SET), and IFNULL of integers (an integer literal makes it a BIGINT;
  IFNULL(id, 5000000000) was an int). View expression columns take the
  database's collation instead of utf8mb4_bin.
- Temporal expressions have MySQL's DATE, DATETIME(fsp) or TIME(fsp) type
  where no values tell it: a view's columns in information_schema.COLUMNS
  (DESCRIBE), CREATE TABLE ... AS SELECT of no rows, and prepared
  statements' result metadata (d + INTERVAL 1 DAY is a DATE, d + INTERVAL 1
  HOUR a DATETIME, DATE(dt) a DATE, TIMEDIFF a TIME, ...). They were text.
- A view column computed by an expression that cannot be NULL is NOT NULL
  in information_schema.COLUMNS (and DESCRIBE) with its type's zero value
  as the default, as in MySQL; every expression column was nullable.
  NOW(), CURDATE(), CURTIME() and friends, UNIX_TIMESTAMP(), PI() and
  RAND() count as NOT NULL there and in CREATE TABLE ... AS SELECT (a TIME
  column defaulting to '00:00:00'), and UUID() is a varchar(36) there.
- information_schema.VIEW_TABLE_USAGE lists the tables and views each
  view's query names, as in MySQL 8.4 (it was missing), and ENGINES
  reports XA support for InnoDB.
- A foreign key whose ON DELETE/UPDATE action is CASCADE, SET NULL or SET
  DEFAULT is refused with MySQL's 1215 when a STORED generated column
  reads one of its columns (CREATE TABLE, ADD FOREIGN KEY, ADD COLUMN).
- A generated column may not read an AUTO_INCREMENT column (MySQL's
  3109, in CREATE TABLE, ADD COLUMN and a MODIFY making a column it reads
  AUTO_INCREMENT); it was accepted.
- information_schema.ROUTINES.ROUTINE_DEFINITION is the routine's body,
  as in MySQL: a parameter list with parentheses (VARCHAR(10)) no longer
  leaves part of itself in front, characteristics (DETERMINISTIC, COMMENT,
  SQL SECURITY, ...) are left out, and a function's BEGIN ... END body is
  kept whole.
- An expression default's COLUMN_DEFAULT (and SHOW COLUMNS Default) has
  its backslashes doubled as well as its quotes escaped, as in MySQL.
- information_schema GENERATION_EXPRESSION, CHECK_CLAUSE and
  STATISTICS.EXPRESSION and SHOW INDEX's Expression list expressions as
  MySQL does, with backslashes doubled and quotes backslash-escaped
  (GENERATION_EXPRESSION escaped only quotes, the others nothing).
- SHOW INDEX reports a primary key part's prefix (Sub_part) and DESC
  (Collation D), as information_schema.STATISTICS already did.
- ALTER TABLE ADD PRIMARY KEY keeps its key parts' prefix lengths and
  DESC (`PRIMARY KEY (v(10) DESC, id)`) for SHOW CREATE TABLE, as CREATE
  TABLE does, and checks them (1089, and 1170 for a whole TEXT column in
  MySQL sessions); DROP COLUMN of a key column keeps the other parts'
  options and a failed ALTER restores them. They were dropped.
- In MySQL protocol sessions a key over a whole TEXT or BLOB column is
  refused with 1170 ("BLOB/TEXT column 't' used in key specification
  without a key length") and over a JSON column with 3152, as in MySQL:
  CREATE TABLE keys and primary keys, CREATE INDEX, ALTER TABLE ADD
  INDEX/UNIQUE, column UNIQUE, and MODIFY/CHANGE of an indexed column to
  such a type. A prefix (`t(100)`), FULLTEXT and SPATIAL keys are fine.
  Such keys were created (Firefly III's migrations got an index MySQL
  refuses). The embedded API keeps indexing TEXT columns.
- A foreign key ON DELETE/UPDATE SET NULL refuses a NOT NULL column with
  MySQL's 1830 (CREATE TABLE, ADD FOREIGN KEY, MODIFY/CHANGE); such keys
  were created and their action then failed.
- A column UNIQUE on a primary key column (`id INT PRIMARY KEY UNIQUE`,
  or a column of a composite primary key) is a unique key of its own, as
  in MySQL: it was a column flag, checked by reading the whole table on
  every write and missing from SHOW CREATE TABLE. Existing tables get the
  key when the database is opened.
- SOUNDEX skips bytes that are no UTF-8 (a binary string's), as MySQL
  does; such a byte was taken as a first letter.
- The number 0 compared with a DATE, DATETIME or TIMESTAMP column is the
  zero date, as in MySQL: `d = 0` found no row through an index on d, and
  `d IN (0, 20240102)` compared no item as a date.
- **sql_mode defaults to MySQL 8.4's**:
  ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,
  ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION (it was
  STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION),
  and sessions now follow NO_ZERO_DATE and NO_ZERO_IN_DATE as MySQL does:
  in strict mode a zero date ('0000-00-00', 0) or a date with a zero
  month or day written by INSERT/UPDATE fails with 1292, such a DEFAULT
  with 1067, and ADD COLUMN of a NOT NULL date without a default over
  existing rows with 1292; IGNORE and non-strict modes store the zero date
  with warning 1264. Without the flags such dates are kept, strict or not
  ('2024-00-10' was refused in every strict session). Zero dates already
  stored, and column defaults, are not checked, so existing rows keep
  working. Applications that write zero dates without setting sql_mode
  need, as on MySQL 8.4, the new `-sql-mode` server flag or `[mysql]
  sql_mode` setting (e.g. STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,
  NO_ENGINE_SUBSTITUTION), which sets @@GLOBAL.sql_mode, the mode sessions
  start with and SET sql_mode = DEFAULT restores. ONLY_FULL_GROUP_BY is
  reported but not enforced. The embedded API without a session keeps
  accepting zero dates.
- An ENUM column written to a YEAR column (INSERT ... SELECT, UPDATE) is
  its position and a SET column its bit mask, read as a year (1 is 2001),
  as in MySQL; it failed with 1366.
- INSERT ... ON DUPLICATE KEY UPDATE on a table whose BEFORE INSERT
  trigger changes a key updates the row the triggered row conflicts with,
  and VALUES(c) and the row alias read the triggered row, as in MySQL (it
  failed with 1062).
- REPLACE on a table whose BEFORE INSERT trigger changes a key replaces
  the rows the row conflicts with after the trigger, as in MySQL (it
  failed with 1062 or replaced the wrong rows). On databases without a
  WAL (:memory:), REPLACE on a table with INSERT or DELETE triggers runs
  in an implicit transaction, so the rows it replaces fire their DELETE
  triggers as in MySQL (the direct path skipped them).
- INSERT into a view over inner joins inserts into the one base table its
  named columns belong to, as in MySQL (INSERT ... SELECT, INSERT ... SET
  and ON DUPLICATE KEY UPDATE too); every such INSERT failed with 1471.
  Naming no columns is 1394, columns of two tables 1393, REPLACE 1395; a
  view computing a column or over an outer join stays 1471 (CHECK OPTION
  and USING joins are not supported yet). A base column left out without
  a default in an INSERT through any view is MySQL's 1423 naming the
  view, and an unknown column in INSERT ... SELECT's SELECT is 1054 (was
  1105) over the MySQL protocol.
- GROUP_CONCAT(... ORDER BY ...) orders rows as MySQL's sort tree does: a
  NULL key compares as its type's zero value (0, '', the zero date or
  time) instead of sorting first, rows with equal keys come out in reverse
  row order, and with DISTINCT each value keeps its first row and that
  row's keys (GROUP_CONCAT(DISTINCT tag ORDER BY created) used the
  smallest key of each value).
- XA statements need no administrator over the native protocol: they are
  transaction control, like BEGIN, and the branch's statements are
  checked themselves.
- XA transactions: XA START/BEGIN, XA END, XA PREPARE, XA COMMIT [ONE
  PHASE], XA ROLLBACK and XA RECOVER [CONVERT XID] follow MySQL's states
  and errors (1397-1400, 1440; JOIN/RESUME/SUSPEND are 1398). XA PREPARE
  detaches the branch from its session, keeping its writes and row locks,
  and any session commits or rolls it back. .NET's TransactionScope sends
  them through MySqlConnector: nopCommerce's installer failed with 1064 on
  XA START. Prepared branches are kept in memory only and do not survive
  a restart. A lock wait timeout (1205) now carries MySQL's message.
- National character types are MySQL's utf8mb3 columns: NVARCHAR(n),
  NCHAR(n), NATIONAL [VAR]CHAR(n), NCHAR VARCHAR(n) and NATIONAL
  CHAR[ACTER] VARYING(n) are VARCHAR/CHAR with CHARACTER SET utf8mb3
  COLLATE utf8mb3_general_ci (a COLLATE clause decides), shown so by SHOW
  CREATE TABLE and information_schema; the NATIONAL forms did not parse.
  utf8mb3 columns (also those of `DEFAULT CHARSET=utf8` tables) refuse
  characters of four bytes such as emoji with 1366, as MySQL does, or
  store them as '?' with a warning in non-strict mode; they were stored.
- A prepared statement may hold MySQL's 65,535 placeholders and a
  connection may keep 16,382 prepared statements (MySQL's
  max_prepared_stmt_count); both limits were 1,024, so Casdoor's first
  start, which inserts its built-in data with one batched INSERT, failed.
  The errors are MySQL's 1390 and 1461 instead of 1105.
- ALTER COLUMN ... SET/DROP DEFAULT and SET VISIBLE/INVISIBLE name a
  column of the table before the statement that no other action of it
  drops or changes, as in MySQL (1054 otherwise): `ALTER COLUMN a SET
  DEFAULT 1, ALTER COLUMN a SET INVISIBLE` and `RENAME COLUMN b TO c,
  ALTER COLUMN c SET DEFAULT 4` are refused.
- CREATE TABLE keys are checked as in MySQL: an unnamed key is named
  against the keys before it only, so a later key of that name fails with
  1061 (`a INT UNIQUE, KEY a (b)` used to rename the column's key to
  a_2). A key prefix length (`c(10)`) needs a CHAR/VARCHAR/BINARY/
  VARBINARY/TEXT/BLOB column and may not exceed its length (1089, also for
  CREATE INDEX and ALTER TABLE), and one equal to the length indexes the
  whole column, shown without the prefix. `FOREIGN KEY index_name (...)`
  names the generated index of a key without a CONSTRAINT name (it was
  ignored).
- Foreign key indexes in ALTER TABLE follow MySQL: an unnamed key that
  serves a generated foreign key index replaces it and takes its name
  (`ADD KEY (b, c)` over a generated `b` is `b`, not `b_2`); an existing
  generated index a new foreign key needs moves after the other keys, as
  MySQL generates it again; a foreign key added with a DROP INDEX of the
  old index gets its own index named after it. In one statement, unnamed
  foreign keys are numbered past the `t_ibfk_N` the statement drops,
  DROP FOREIGN KEY and DROP CHECK run before the column changes they
  allow (`DROP CHECK c, RENAME COLUMN a TO x`), and a DROP INDEX a foreign
  key needs is 1553 even when ADD COLUMN would have made its index again.
- A multi-action ALTER TABLE applies its actions in MySQL's order, not as
  written: DROP INDEX, then RENAME INDEX (several at once, so two keys can
  swap names), then column changes (dropped columns, changed ones, added
  ones), then the added keys and foreign keys, which name the new columns
  (`ADD KEY (x), CHANGE d x INT` works; `ADD KEY (c), DROP COLUMN c` is
  1072). Column actions name the table's columns before the statement:
  `MODIFY a ..., RENAME COLUMN a TO y` is 1054 and `ADD COLUMN e ..., DROP
  COLUMN e` 1091, as in MySQL, while `DROP COLUMN b, ADD COLUMN b ...`
  works. A column's UNIQUE attribute is an added key at its place in the
  statement. A failed ALTER TABLE no longer leaves an index invisible
  (ALTER INDEX), renamed in the table or reordered after a MODIFY.
- An ALTER TABLE with several actions names its unnamed keys as MySQL
  does: after the statement's DROP INDEX and RENAME INDEX actions,
  wherever they are written. `ADD INDEX (a, c), DROP INDEX a` names the
  new key `a`, not `a_2` (Phinx migrations write such statements; Passbolt's
  folders_relations keys differed from MySQL's). A named key colliding
  with an unnamed one before it is 1061, and a DROP INDEX of a key the
  statement adds is 1091, as in MySQL. A foreign key's index may be
  dropped when the same statement adds a replacement (`DROP INDEX k, ADD
  INDEX (fk_col)`; it was refused with 1553), and the 1553 message names
  the key as written ("Cannot drop index 'k'"). FULLTEXT keys over a
  missing column fail with 1072, not 1054.
- An INTERVAL's amount may be any expression, as in MySQL: `INTERVAL
  DAYOFWEEK(d) - 1 DAY`, `INTERVAL (HOUR(t) * 60 + MINUTE(t)) MINUTE`,
  `INTERVAL 2 * 3 DAY`. Only literals, function calls and parenthesis-free
  operands parsed, so Superset's MySQL time grains (second, minute, week,
  month, year) failed with 1064. `INTERVAL(n, ...)` is still the function.

- `GROUP BY c ORDER BY c DESC` over an index leading with c accumulates
  each group's rows in descending key order, as MySQL's backward index
  scan does: floating SUM/AVG and STD/VARIANCE results now have MySQL's
  last digits, and GROUP_CONCAT without ORDER BY and a case-insensitive
  group's shown value follow that order.

- SHOW CREATE TABLE (CHECK constraints, generated columns) and view
  texts print a one-value `x IN (v)` as `(x = v)` and `NOT IN (v)` as
  `(x <> v)`, as MySQL does: Superset's `CHECK (datasource_type IN
  ('table'))` read differently from MySQL's schema.

- A system variable's name may be backquoted, as MySQL allows and
  connectors write it: ``SELECT @@GLOBAL.`innodb_page_size` `` and
  ``@@`version_comment` `` read the variable (they failed with 1054, so
  GLPI's installer stopped at its requirement check), and the result
  column is named as written.

- A replicated transaction over 8 MiB of rows is applied on the slave in
  one piece: it travels as several entries, and the slave applied each as
  it arrived, so its readers saw part of the transaction (16, 32, 48 of 60
  rows), and a slave stopped between two entries kept the first ones. The
  slave now holds the entries and applies the transaction with the last
  one; its replication position stays before them until then, so a
  reconnect or restart receives them again. Masters mark the entries
  (flags of the row payload); older slaves ignore the flags.

- Views over derived tables, UNION/UNION ALL and window functions print
  MySQL's canonical text in SHOW CREATE VIEW and
  `information_schema.VIEWS.VIEW_DEFINITION` too (`row_number() OVER
  (PARTITION BY ... ORDER BY ... )`, frames as `ROWS BETWEEN ... AND
  ...`); they printed the text as written, which schema tools such as
  Liquibase reported as a changed view. An ORDER BY or HAVING alias of a
  plain column item prints the column, as MySQL does.

- SHOW CREATE VIEW and `information_schema.VIEWS.VIEW_DEFINITION` print
  MySQL's canonical query text (qualified columns, named items,
  parenthesized joins, `count(0)`, ...), which schema tools compare;
  `VIEW_DEFINITION` printed a subquery as a Go pointer (`&{0x...}`).
  Shapes the canonical writer does not cover keep the stored text. A view
  over a view whose columns are qualified by the inner view's name
  (`SELECT v1.id FROM v1`, as MySQL's text writes them) failed with
  "column not found".

- A replication master no longer serializes commits through their fsync:
  the replication ordering lock was held while each commit waited for
  its WAL, so concurrent commits could not share fsyncs (sysbench
  oltp_read_write: 105 transactions/s with a slave, 515 now). A commit is
  still acknowledged only once it is durable.

- A replication slave catching up a backlog is no longer dropped: the
  master sent every unacknowledged entry again on each tick (100 ms) until
  its write deadline closed the connection, and the slave waited for one
  fsync per applied entry. Entries now go once per connection, in frames
  of at most 8 MiB, and the slave makes each frame durable with one fsync
  before acknowledging it. A slave down for 30 s under sysbench load now
  catches up within seconds of restarting.

- Replication is row-based and available in the server. A master with a
  WAL now ships what each transaction committed (rows and index entries,
  foreign key actions included) instead of the statement text, so a
  slave no longer diverges on user variables, `NOW()`, `UUID()`, `RAND()`,
  `LAST_INSERT_ID()`, the session's `time_zone` or `sql_mode`, or
  temporary tables (a statement `sql_mode = ''` let through failed on the
  slave and stopped replication). DDL still replicates as text. The rows a
  slave applies are logged to its WAL first. Slaves refuse writes from
  their own sessions with MySQL's error 1290, report `@@read_only = 1` and
  do not run events. `cobaltdb-server` takes `-replication-role
  master|slave`, `-replication-listen`, `-replication-master`,
  `-replication-mode`, `-replication-token-file` (or
  `COBALTDB_REPLICATION_TOKEN`; a token of 16+ characters is required) and
  `-replication-tls-*`, or the `[replication]` config section.

- Stored programs (CREATE/DROP PROCEDURE, FUNCTION, TRIGGER and EVENT, and
  CALL) are allowed to a user holding every privilege on every table
  (`GRANT ALL ON *`), as migration tools (Flyway, Liquibase) need, unless
  the body holds an administrator-only statement; they were
  administrator-only. Table-scoped users are still refused.
- Unnamed foreign keys are numbered `t_ibfk_N` among the unnamed keys only,
  as in MySQL (a named key before them no longer takes a number), and a
  foreign key's generated index is listed where the key is defined in
  CREATE TABLE. Applications that dropped a generated name of a table
  mixing named and unnamed foreign keys may see a different number.

- A column declared `DEFAULT (NULL)` keeps the expression default in SHOW
  CREATE TABLE (also on TEXT/BLOB/JSON columns) and reports EXTRA
  `DEFAULT_GENERATED` in information_schema.COLUMNS, as MySQL does; the
  clause was dropped (TYPO3 declares its TEXT columns so).

- DECIMAL writes keep MySQL's digits: a non-strict (IGNORE or non-strict
  sql_mode) write of an out-of-range value into a DECIMAL with more than
  15 digits stores the type's largest value (999999999.999999999 for
  DECIMAL(18,9); it stored 1000000000.000000000, past the type), a
  division of a long DECIMAL keeps do_div_mod's digits, and a DECIMAL
  value held as a double is no longer read with its binary noise in
  divisions, JSON and IF/CASE branches (-75217488.8 / 1.0725 was off from
  the eighth decimal).

- More DECIMAL results match MySQL to the last digit: `TRUNCATE(4.35, 2)`
  is 4.35 (it was 4.34; a DOUBLE argument keeps MySQL's float method),
  AVG of DECIMAL values divides with MySQL's digits for the argument's
  declared scale (AVG over DECIMAL(20,5) shows its ninth digit truncated,
  over DECIMAL(20,6) keeps eighteen), a window SUM/AVG of a long decimal
  literal keeps all its digits, chained DECIMAL + - * no longer drift by a
  unit, sums of 16- and 17-digit results are exact, and products past
  scale 30 keep MySQL's digits (shown rounded to 30 decimals).

- DECIMAL values with 16 or more significant digits at their scale are
  exact: a DECIMAL(32,12) column holding `4288.100000000000` was returned
  as `4288.100000000001` (results were rounded as value * 10^scale in
  floating point), results such as `100000.1 - 0.000000000001` lost their
  last digits, and SUM/AVG of such values drifted in the last place.
  Values are now written from their shortest decimal text, arithmetic
  whose result needs more digits than a double holds stays exact, and
  DECIMAL sums continue exactly once they near a double's precision, as
  in MySQL. Found with Firefly III, whose balances are DECIMAL(32,12).

- CREATE, ALTER and DROP DATABASE are allowed to users holding the global
  CREATE, ALTER or DROP privilege (`GRANT ALL ON *`), as in MySQL; they were
  administrator-only, so Rails' `db:create` failed for an application
  account. Table-scoped grants are still refused.

- `ALTER DATABASE ... CHARACTER SET/COLLATE` (and `CREATE DATABASE` of a
  new, empty database with those options) sets the database's default
  collation, as in MySQL: tables created afterwards without their own
  COLLATE/CHARSET take it, and `@@collation_database`,
  `@@character_set_database`, `information_schema.SCHEMATA` and SHOW CREATE
  DATABASE report it; the setting persists. These statements changed
  nothing, so applications that alter their database to a case-insensitive
  collation before creating tables (Huginn) got case-sensitive tables.
  Existing tables keep their collation; the server's default
  (`-default-collation`) still applies to databases that set none.
- SHOW CREATE TABLE lists keys in MySQL's order after ALTER TABLE: keys
  are sorted again from their previous order, so a UNIQUE key whose column
  became NOT NULL and then nullable again stays ahead of the other
  nullable UNIQUE keys. `ALTER TABLE t ADD PRIMARY KEY (...), DROP PRIMARY
  KEY` replaces the key (MySQL drops first) instead of failing with 1068.

- Writes across temporal types follow MySQL: a DATE-typed value into a
  TIME column is 00:00:00 and a TIME-typed one into a DATE/DATETIME column
  is that time on today's date (they failed with 1292 or stored the zero
  date). INSERT ... SELECT applies the YEAR and temporal conversions too,
  and passes exact DECIMAL and BIGINT UNSIGNED values as numbers rather
  than text (`SELECT i / 3` into a TIME column under IGNORE is clipped to
  838:59:59; it was read as text and stored 00:00:00).

- A temporal expression written to a YEAR column stores its year, as in
  MySQL (`SET y = CURDATE()`, `DATE(t)`, `CAST(... AS DATE)`; a TIME gives
  the current year); a plain DATE/DATETIME column copied there is out of
  range (1264). Both failed with 1265. Under INSERT/UPDATE IGNORE or a
  non-strict sql_mode a number past TIME's range is clipped to
  ±838:59:59 with warning 1264 (it was 00:00:00 with 1292).

- An ENUM column copied into a numeric column (INSERT ... SELECT, UPDATE
  ... SET from a joined column) stores the member's position and a SET
  column its bit mask, as in MySQL (it failed with 1366 on the member's
  text).

- Arithmetic with a text operand is DOUBLE next to DECIMAL values too, as
  in MySQL: `'0.1' + d` of 0.20 is `0.30000000000000004` (it was rounded
  to 0.3) and a 17-digit DECIMAL plus `'0.0001'` is a double (it was an
  exact DECIMAL); such columns are declared DOUBLE.

- JSON_ARRAY/JSON_OBJECT/JSON_ARRAYAGG embed DECIMAL values past 15
  digits with their scale (`1234691346912.4690` lost its trailing zero),
  and an exact AVG in MySQL's nine-digit words.

- AVG of DECIMAL values whose result needs more digits than a double
  holds is computed exactly at MySQL's scale: AVG of DECIMAL(15,2) values
  near 10^13 is `2808641972530.882500` (it printed `...882300`), in plain,
  grouped and window aggregates.

- SHOW STATUS reports InnoDB's row lock and row counters, which
  monitoring dashboards graph: Innodb_row_lock_waits,
  Innodb_row_lock_time (and _avg, _max), Innodb_row_lock_current_waits,
  Innodb_deadlocks, and Innodb_rows_inserted/updated/deleted.

- SHOW STATUS reports `Aborted_clients`: authenticated MySQL connections
  that ended without COM_QUIT (dropped, killed, timed out), as MySQL
  counts them. It was always 0, so monitoring could not see applications
  leaking connections.

- JSON_CONTAINS, MEMBER OF, JSON_OVERLAPS and JSON_VALUE ... RETURNING
  SIGNED keep JSON integers past 2^53 exact (neighbours were contained in
  each other), and JSON_MERGE_PRESERVE/JSON_MERGE_PATCH keep DOUBLE
  members as DOUBLEs (`[1.0]` merged printed `[1]`).

- JSON integers past 2^53 compare exactly in comparisons and ORDER BY
  (`j->'$.k' = 9007199254740995` no longer matches 9007199254740996), as
  in MySQL's binary JSON; JSON doubles still compare as doubles.

- SUM of integers that leaves BIGINT stays exact, as MySQL's DECIMAL SUM
  does (`9232379236109516799`, not `9232379236109517000`), in plain,
  grouped, DISTINCT and window aggregates. A hash join of an integer
  column with a text column holding integers past 2^53 now finds its
  rows (the text side was keyed by its double and nothing joined).

- Integer values past 2^53 keep their exact value in primary keys and
  comparisons. A BIGINT primary key given as a string
  (`'10020000000000003'`, as ORMs bind ids) was keyed through a double:
  the row was stored under a neighbouring key, so `WHERE id = <value>`
  missed it and an id two away failed with a false duplicate key
  (Apache Answer could not install). An integer column compared with an
  integer string (`q = '10010000000000005'`) matched its neighbours on
  table scans while an index lookup did not. Rows written under such
  keys by earlier versions are reported by CHECK TABLE and moved by
  REPAIR TABLE.

- A CHAR/VARCHAR/TEXT/ENUM/SET column among the arguments of COALESCE/
  IFNULL (or the branches of IF/CASE) makes the result a string, as in
  MySQL 8.4: `COALESCE(i, s)` of 5 is `'5'` and `IFNULL(d, s)` of a
  DECIMAL(6,2) 2.5 is `'2.50'` (they were numbers whenever every row took
  the number branch). An INTERVAL amount that is a DOUBLE (exponent
  literal, DOUBLE function, parameter bound to a float) rounds half to
  even: `INTERVAL 2.5e0 DAY` is 2 days (it was 3; the DECIMAL `2.5` stays
  3), and placeholders bound to floats count as DOUBLEs wherever MySQL's
  DOUBLE rules apply.

- A SELECT over a view or derived table whose columns cannot be typed
  (a view over UNION, for one) still types the expressions that do not
  read them: `SELECT COUNT(*) FROM v` is BIGINT in the COM_STMT_PREPARE
  response (it was VARCHAR), and views over set operations are typed by
  their first branch.

- COM_STMT_PREPARE responses declare MySQL's column types for more
  expressions, where they were VARCHAR because the probe reads no rows:
  BIT_AND/BIT_OR/BIT_XOR and bit operators (BIGINT UNSIGNED), MIN/MAX/
  SUM/AVG with DISTINCT and over expressions, SUM/AVG of string columns
  (DOUBLE), DOUBLE literals and math functions (EXP, POW, ATAN2, ...),
  TRUE/FALSE, NOW()/CURDATE()/CURTIME() and UNIX_TIMESTAMP(). Clients
  that type results from the prepare response (Prisma) read these
  columns as strings before.

- SHOW CREATE TABLE and information_schema.COLUMNS show a DATETIME,
  TIMESTAMP or TIME column of precision 0 as the bare type and a
  `CURRENT_TIMESTAMP(0)` default or ON UPDATE as `CURRENT_TIMESTAMP`, as
  MySQL 8.4 does (`timestamp(0)` and `CURRENT_TIMESTAMP(0)` were kept,
  e.g. for Prisma's migrations, so schema diffs against MySQL reported
  those columns).

- A derived table whose body is a WITH query, or `SELECT *` of another
  derived table, now types its columns: `SELECT COUNT(*) FROM (WITH s AS
  (...) SELECT * FROM s) t` is BIGINT in the COM_STMT_PREPARE response
  (it was VARCHAR, so Prisma returned Umami's paged session counts as
  strings), and DECIMAL columns read through such tables keep their
  scale.

- A BIGINT UNSIGNED value past BIGINT given to a TIME function (TIME,
  HOUR, SECOND, TIME_TO_SEC, ADDTIME, SUBTIME, TIMEDIFF) or to CAST AS
  TIME is read as the signed integer MySQL reads: `TIME(18446744073709551615)`
  is `-00:00:01` and `ADDTIME('10:00:00', 18446744073709551614)` is
  `09:59:58` (they were NULL).

- A column declared `NULL` cannot be part of the primary key: `CREATE
  TABLE t (id INT NULL PRIMARY KEY)`, `PRIMARY KEY (c)` over a `c ... NULL`
  column, and `ALTER TABLE ... ADD/MODIFY/CHANGE` declaring a key column
  `NULL` fail with MySQL's 1171 ("All parts of a PRIMARY KEY must be NOT
  NULL; if you need NULL in a key, use UNIQUE instead"). They were
  accepted and the column silently stayed NOT NULL.

- `SOUNDEX` counts MySQL's letters: A-Z, a-z and every character from
  U+00C0. An emoji or other symbol first character is kept
  (`SOUNDEX('💡b')` is `'💡100'`; it was `'B000'`) and characters such
  as `ª` are skipped.

- `ROUND` of a BIGINT with negative digits whose result does not fit a
  BIGINT fails with 1690, as in MySQL 8.4:
  `ROUND(9223372036854775806, -1)` and `ROUND(9223372036854775807, -19)`
  were a DOUBLE (9.223372036854776e18) or 0.

- `HEX` of a number past BIGINT follows MySQL 8.4: BIGINT UNSIGNED
  values are exact (`HEX(18446744073709551615)` is `FFFFFFFFFFFFFFFF`)
  and other numbers are clamped to BIGINT (`HEX(1e19)` is
  `7FFFFFFFFFFFFFFF`); both came out as `8000000000000000`. A TIME, DATE
  or DATETIME value passed to an integer parameter (LEFT's length,
  REPEAT's count, SUBSTR's position, ...) is its number:
  `LEFT('abcdef', MAKETIME(0, 0, 3))` is `'abc'` (it was `''`).

- An IF/IFNULL/COALESCE/CASE is a string when a branch is a string
  function (CONCAT, LEFT, UPPER, ...) or a nested IF/IFNULL/COALESCE/
  NULLIF/CASE with a string branch, not only when a branch is a string
  literal, so its number branches are returned as text, as in MySQL 8.4:
  `HEX(IFNULL(100, IF(c, 0, '')))` is `'313030'` (it was `'64'`) and
  `IF(1, 10, LEFT('abc', 1)) < '9'` compares strings.

- `YEAR(d)` is typed as an integer function like `MONTH(d)`: `AVG(YEAR(d))`
  is a DECIMAL with four decimals (`2007.6667`; it was the DOUBLE
  2007.6666666666667), and `CREATE TABLE ... SELECT YEAR(d)` makes a
  `year` column, as MySQL 8.4 does (it was `bigint`).

- `ALTER TABLE ... ADD PRIMARY KEY` over a column the table lacks is
  MySQL's 1072 "Key column 'c' doesn't exist in table" (it was 1176, the
  code of a missing key).

- ALTER TABLE ... MODIFY/CHANGE of a column recomputes the generated
  columns that read it (directly or through another generated column) over
  its converted value, as MySQL does: `CONCAT(c, 'x')` of a `c` changed to
  DECIMAL(4,1) is `'2.8x'`. They kept the values computed from the old
  type (`'2.75x'`), so lookups by the generated column missed rows.

- Hex and bit literals passed to number parameters are their numbers, as
  in MySQL 8.4: lengths and counts (`REPEAT('x', 0x03)` is `'xxx'`,
  LPAD, MID, LEFT, SPACE, ELT), date parts (`MAKEDATE(0x07e8, 0x01)`,
  MAKETIME, WEEK's mode, FROM_DAYS, FROM_UNIXTIME), INTERVAL amounts,
  TRUNCATE's digits and EXPORT_SET's arguments; most gave 0, `''` or
  NULL. CONV, BIN and OCT read a hex or bit literal's value whatever the
  from_base (`BIN(0x41)` is `'1000001'`, `CONV(0x41, 16, 10)` is 65).
  DAY, MONTH and YEAR of a fractional number below one, or of a zero-day
  date number with a fraction, are 0 (`DAY(0.1)`; it was NULL).

- Temporal values and BIT columns follow MySQL 8.4 in more places. Bit
  operators read DATE, DATETIME and TIME values as their numbers
  (`SEC_TO_TIME(1000) >> 7` is 12, `CAST('2024-01-02' AS DATE) | 0` is
  20240102; they read the leading digits). A truth value compared with a
  TIME is 1 or 0 (`(0 = 1) >= SEC_TO_TIME(1)` is 0). A zero DECIMAL made
  by `-`, `*`, `/`, `%`, MOD or AVG is `0` in JSON and in string columns
  (`JSON_ARRAY(1.5 - 1.5)` is `[0]`; it was `[0.0]`). A date-time with a
  fraction stored in a DATE column, or written to an integer column, is
  rounded to the second first (`'1999-12-31 23:59:59.999'` stores
  2000-01-01 and 20000101000000; a TIME(3) `'23:59:59.999'` is 240000,
  where 235960 was stored). A DOUBLE written to a BIT column is truncated
  (1.5e0 stores 1), and an out-of-range BIT value written with IGNORE or
  outside strict mode has every bit set, negative numbers too (-1 stored
  0). ADDTIME/SUBTIME of a string or number first argument return six
  fractional digits when there are microseconds and none otherwise
  (`ADDTIME('00:00:01.5', 1)` is `'00:00:02.500000'`), and read text up
  to junk (`ADDTIME(0, '12x')` is 00:00:12; it was NULL).

- A DECIMAL value written to a text column keeps its scale, as MySQL 8.4
  writes it: a `DECIMAL(8,3)` 1.5 stores `'1.500'` and the literal 1.50
  `'1.50'` (they stored `'1.5'`), and a quotient or AVG keeps its internal
  nine-digit fraction (`i / 3` stores `'1.666666666'`). `INET_ATON` reads
  a DECIMAL argument's text (`INET_ATON(1.0000)` is 1.0.0.0).
- Outside strict mode a number written to a short text column is its text
  cut to the column's length, as MySQL 8.4 stores it (`INSERT IGNORE` of
  123456 into `VARCHAR(4)` is `'1234'`; the whole number was stored, and
  the row then failed later writes), and a multi-table UPDATE rounds a
  DOUBLE half written to an integer column to even.
- DATE, DATETIME and TIME values written to numeric columns are their
  numbers, as in MySQL 8.4 (they failed with 1265): `INSERT INTO t (n)
  SELECT dt FROM s`, `UPDATE t, s SET t.n = s.dt` and `INSERT INTO t (n)
  VALUES (CURDATE())`; a DATE column copied into an integer column is its
  YYYYMMDD000000 date-time number, MySQL's field conversion.
- A derived table, CTE or view materializes an AVG or a division at its
  DECIMAL scale, as MySQL 8.4 does: `SELECT a * 3 FROM (SELECT AVG(g) a
  FROM t) d` reads `a` as 1.3333 and is 3.9999 (it computed on the full
  float and gave 4.0000), and `a = 1.3333` holds.
- The main query of a WITH statement names its expression columns after
  their text, as a plain SELECT does (`WITH c AS (...) SELECT a * 3,
  MAX(a) FROM c` has columns `a * 3` and `MAX(a)`; they were `expr`,
  `MAX()` and, after a recursive CTE, `col0`).
- Aggregate typing follows MySQL 8.4: a DOUBLE argument of `BIT_AND/OR/XOR`
  rounds half to even (`BIT_OR(0.5e0)` is 0), an IF/CASE/COALESCE with a
  DOUBLE branch is a DOUBLE (`SUM(IF(c, d, f))` adds floats), integer
  functions are integers next to a DECIMAL (`LENGTH('abc') / 2` is
  `1.5000`), AVG of integers shows scale 4 in string contexts, and AVG
  in JSON has nine-digit fractions (`JSON_ARRAY(AVG(g))` is
  `[1.666666666]`).
- Aggregates read their arguments as MySQL 8.4 does: `BIT_AND/OR/XOR` of
  a DATE, DATETIME or TIME column use its number (`BIT_OR` of DATEs ORs
  the YYYYMMDD values; it read the year) and of an ENUM its position,
  `STD`/`VARIANCE` of text count each value by its leading number (0 for
  `'a'`; they were NULL), and `JSON_ARRAYAGG`/`JSON_OBJECTAGG` of no rows
  are NULL inside expressions too (`JSON_LENGTH(JSON_ARRAYAGG(x))` was 1).
- String functions that build a string from literals (`EXPORT_SET`,
  `MAKE_SET`, `REPEAT`, `SPACE`, `INSERT`, `ELT`, `QUOTE`, `SOUNDEX`,
  `SUBSTRING_INDEX`) compare under the connection's collation, as
  literals do in MySQL 8.4 (`REPEAT('A', 2) = 'aa'` holds under a `_ci`
  default).
- A TIME value plus an interval with date parts is the DATETIME on the
  statement's day plus it, as in MySQL 8.4: `time_col + INTERVAL 1 DAY`,
  `DATE_ADD(time_col, INTERVAL 1 MONTH)` and `ADDDATE(time_col, 1)` work
  (they were NULL); time-only intervals keep a TIME.
- A join with a view over UNION or a derived set operation checks its
  qualified names against the first branch's columns:
  `(SELECT a FROM t UNION SELECT d FROM u) x JOIN u ON x.d = u.b` is
  MySQL's 1054 (it read the other table's `d` and returned rows).
- A number or TRUE/FALSE branch of an IF/CASE/COALESCE/IFNULL that also
  has a string literal branch is returned as text, MySQL 8.4's string
  result type (`HEX(IF(FALSE, 'x', -1))` is `2D31`; TRUE is `'1'`), and
  GREATEST/LEAST of DECIMALs show the larger scale
  (`CONCAT(GREATEST(1, 2.50))` is `2.50`).
- Date functions read a TIME value as the date-time it is on the
  statement's day, as MySQL 8.4 does: `DATE_FORMAT(time_col, '%H:%i')`
  is `10:30` and `DATE(time_col)`, `YEAR`, `DAYNAME`, `DATEDIFF`,
  `TIMESTAMP` and `UNIX_TIMESTAMP` of it work (they were NULL).
- `CONV`, `BIN` and `OCT` read text as MySQL 8.4 does: the leading
  integer without an exponent (`BIN('1e2')` is 1), a leading `+`, and
  64-bit limits (`CONV('99999999999999999999', 10, 2)` is 64 ones; a
  negative from_base clamps to BIGINT).
- `%` and `MOD` with a DOUBLE operand are fmod, as in MySQL 8.4:
  `3.14159 % 1e0` is `0.14158999999999988` (the DECIMAL remainder was
  taken).
- A text `BETWEEN` bound that names no date is the zero date next to a
  DATE/DATETIME/TIMESTAMP column, as in MySQL 8.4:
  `t BETWEEN 'a' AND '2024-12-31'` holds and `t BETWEEN 0 AND 'b'` does
  not (they compared as strings the other way), with or without an index
  on the column.
- `FIELD` reads hex and bit literals as numbers when a number takes part
  (`FIELD(65, 0x41)` is 1 and `FIELD(0, 0x616263)` is 0), as MySQL 8.4
  compares them as DOUBLE.
- `REGEXP_REPLACE` reads its replacement in ICU's syntax, as MySQL 8.4
  does: a backslash makes the next character literal (`'a\\b'` gives
  `ab`), `$n` names the longest existing group number (`$1z` is group 1
  and `z`) and `${name}` a named group; any other `$` is 3887 and a
  missing group 3686.
- A TIME value used as a condition is its number, as in MySQL 8.4:
  `WHERE time_col`, `IF(TIME('00:00:03'), ...)`, `NOT`, `AND`/`OR`, `XOR`
  and `IS TRUE` treat `00:00:05` as 5, true (as text it had no leading
  number and was false).
- A division with a text operand is DOUBLE (`' 5 ' / -9223372036854775808`
  is `-5.421010862427522e-19`; it was 0), `DIV` of a BIGINT past 2^53 and
  a DECIMAL is exact (`9223372036854775807 DIV 3.14159` is
  `2935892983124715767`) and its quotient past BIGINT without an
  UNSIGNED operand is 1690, and predicates (LIKE, IN, BETWEEN, IS NULL)
  are integers next to a DECIMAL (`(x LIKE y) % 1.0000` is `0.0000`), as
  in MySQL 8.4.
- An exponent literal default of a temporal column is shown as the value
  the column stores (`TIME DEFAULT 1.5e3` is `00:15:00` in SHOW CREATE
  TABLE and `COLUMN_DEFAULT`; it was `00:00:00`), as in MySQL 8.4.
- `JSON_MERGE_PATCH` follows MySQL's NULL rule: a NULL argument makes the
  result NULL until a later patch that is not an object replaces it
  (`JSON_MERGE_PATCH(NULL, '[1]')` is `[1]`; it was NULL), and
  `LEAST`/`GREATEST` of strings and numbers return a string
  (`HEX(LEAST('12', 0))` is `30`), as in MySQL 8.4.
- Bit operator results, comparisons and TRUE/FALSE are integers in
  DECIMAL arithmetic, as in MySQL 8.4: `(5 & 7) / 1` is the DECIMAL
  `5.0000` (it was a DOUBLE), so `(5 & 7) / 1 + 18446744073709551615` no
  longer fails with 1690, and `(5 | 0) * 1.5` is `DECIMAL(23,1)`.
- Queries over views report MySQL's 1054 naming the clause: `ORDER BY n`
  past the width of `*` over a view evaluated as a result (it sorted by
  nothing), an unknown name in such a query's WHERE (`'where clause'`,
  it was `'field list'`) and a joined view's missing column
  (`Unknown column 'v.id' in 'on clause'`).
- Writes through a view are refused as MySQL refuses them when the view
  has a window function in its select list (UPDATE/DELETE 1288, INSERT
  1471), a subquery in its select list (INSERT and DELETE) or, for a view
  of one table, a WHERE subquery reading that table; an UPDATE through a
  join view whose WHERE subquery reads the table it changes is 1288. Such
  writes used to reach the base table. `information_schema.VIEWS`
  reports these views with `IS_UPDATABLE` `NO` as MySQL does.
- A date number with a fraction is read as MySQL reads it: the integer
  part is the date number and the fraction the microseconds of a
  YYYYMMDDhhmmss one (`YEAR(20240101.5)` is 2024 and
  `DATE(20240101123045.5)` is `2024-01-01`; they were NULL, and
  `CAST(20240101123045.5 AS DATETIME(1))` lost its `.5`). `ADDTIME` and
  `SUBTIME` read a number past TIME's range as a date-time
  (`ADDTIME(20240101123045, '1')` is `2024-01-01 12:30:46`, it was the
  TIME `12:30:46`), as in MySQL 8.4.
- `MOD` and `%` of an integer past 2^53 and a DECIMAL are exact
  (`9223372036854775807 % 2.5` is `2.0`; it was `0.5`), `MOD` keeps its
  operands' larger scale in string contexts (`CONCAT(MOD(7, 1.00))` is
  `0.00`) and its result precision is the larger operand precision, and
  `TRUE`/`FALSE` and predicate results are integers in arithmetic
  (`1 + TRUE` is BIGINT 2 and `-1 * FALSE` is `0`; they were DOUBLEs and
  `-0`), as in MySQL 8.4.
- `DIV` of a BIGINT UNSIGNED value by a DECIMAL is exact
  (`18446744073709551615 DIV 1.0000` failed with 1690), and `SEC_TO_TIME`
  reads a hex literal as its number (`SEC_TO_TIME(0x41)` is `00:01:05`),
  as in MySQL 8.4.

- `LOG(b, NULL)` is NULL (it computed `LOG(b)`), `SEC_TO_TIME` of a
  DECIMAL keeps its scale (`SEC_TO_TIME(1.0000)` is `00:00:01.0000`) and
  `FROM_DAYS` reads text by its leading integer, as in MySQL 8.4.

- String functions of literals (`TRIM('ABC')`, `CONCAT('AB', 'C')`,
  `LEFT('ABC', 2)`) compare and match regular expressions under the
  connection collation, as the literals do and as in MySQL 8.4:
  `TRIM('ABC') = 'abc'` holds under a case-insensitive default.

- `JSON_EXTRACT('null', '$[0]')` is a JSON null rather than SQL NULL, as in
  MySQL 8.4 (`$[0]` of a scalar is the scalar).

- JSON modification functions read `$[0]` of an object as the object, as
  MySQL 8.4 does: `JSON_ARRAY_APPEND('{"a": 1}', '$[0]', 2)` is
  `[{"a": 1}, 2]` (it failed with "encountered a cycle"). JSON_SET,
  JSON_INSERT, JSON_REPLACE and JSON_ARRAY_* refuse wildcard and range
  paths with 3149 (`JSON_REPLACE(j, '$.*', v)` returned `j`).

- In BETWEEN over a DATE/DATETIME column, an integer bound that names no
  date is the zero date, as in MySQL 8.4: `t BETWEEN 4294967295 AND
  '2024-12-31'` holds and `t BETWEEN '2023-01-01' AND 99999999999999`
  does not (fractional bounds keep comparing the column's number).

- `+ - *` of a DECIMAL value with an integer or DECIMAL past 2^53 is exact,
  as in MySQL 8.4: `2.5 * 9007199254740993` is 22517998136852482.5 and a
  BIGINT column minus a DECIMAL(10,2) one keeps its cents. They went
  through a float64 and lost their last digits.

- AND and OR no longer evaluate their right operand when the left decides
  the result, as in MySQL: `0 AND EXP(2024)` is 0 and `1 OR EXP(2024)` is
  1 instead of an out-of-range error (as is `WHERE a < 0 AND <expression
  that fails>` for rows the left side rejects).

- SHOW CREATE TABLE and `information_schema.COLUMNS.COLUMN_DEFAULT` show
  literal defaults of integer columns as the column stores them, as
  MySQL 8.4 does: `SMALLINT DEFAULT 2.75` is '3', `INT DEFAULT '7.5'` is
  '8', `TINYINT DEFAULT -2.5` is '-3', `INT DEFAULT 0x10` is '16' (it was
  printed as an expression default).

- `ALTER TABLE ... MODIFY` from TIME to DATETIME, TIMESTAMP or DATE puts
  each time on the statement's day (past 24 hours on later days), as
  MySQL 8.4 does; it failed with 1292.

- UPDATE through a view over inner joins of base tables changes the base
  table its SET columns belong to, as in MySQL 8.4 (it was 1288); SET
  columns of two tables are 1393, ORDER BY/LIMIT 1221.
  `information_schema.VIEWS.IS_UPDATABLE` reports such views as YES.

- A join's qualified column that its table lacks is MySQL's 1054 naming
  the clause (`ON d.id = ...` over a derived table without `id`, `ORDER BY
  t2.nope`). The unknown `d.id` read another table's `id`, so the join
  returned rows, and an unknown ORDER BY column was ignored. `ORDER BY n`
  / `GROUP BY n` past the select list is 1054 for aggregate queries,
  derived tables and set operations too (they sorted by nothing or said
  1105).

- REPLACE in a transaction or on a disk database deletes the rows its new
  row conflicts with key by key, PRIMARY first and then the unique keys in
  MySQL's key order, as MySQL meets the conflicts, so DELETE triggers fire
  in MySQL's order (they fired in row order).

- An explicit AUTO_INCREMENT value raises the counter only when its row is
  stored, as in InnoDB: a row that ON DUPLICATE KEY UPDATE turns into an
  update, that INSERT IGNORE skips, or that a CHECK, a foreign key or
  another UNIQUE key refuses leaves the counter alone. The next generated
  id used to follow the refused value.

- Inside a transaction, an UPDATE may give a row a UNIQUE value that an
  earlier statement freed by updating or deleting its holder, as in
  MySQL (`UPDATE t SET a = 7 WHERE id = 5; UPDATE t SET a = 4 WHERE id =
  10` where row 5 held 4). It failed with 1062 because the check found the
  committed holder in the index. UPDATE IGNORE, which runs row by row,
  skipped such rows.

- A primary key over a VIRTUAL generated column is refused with 3106, as
  in MySQL 8.4 (CREATE TABLE and ADD PRIMARY KEY); STORED ones stay
  allowed. Through the embedded API, an INTEGER primary key that is a
  STORED generated column no longer takes a row id when an INSERT leaves
  it out: its rows were keyed 1, 2, ... while holding the computed value,
  so lookups by the key missed them.

- A number as an ENUM or SET column's DEFAULT follows MySQL 8.4: its text
  must name a member (`ENUM('a','b') DEFAULT 2` is 1067), and the default
  is the member at that position or the SET members of that bit mask
  (`ENUM('2','1') DEFAULT 1` is '2'). Such defaults were stored as the
  number's text.

- Duplicate-key errors write a DECIMAL value at its column's scale, as
  MySQL 8.4 does (`Duplicate entry '0.0' for key 't.u'` for DECIMAL(4,1),
  `'1.500-0.0'` for a composite key); they wrote the index key's number
  ('0'). ADD PRIMARY KEY over a column holding NULL reports MySQL's 1138
  message alone ("Invalid use of NULL value").

- A DEFAULT on a generated column (CREATE TABLE, ADD COLUMN, MODIFY,
  ALTER COLUMN SET DEFAULT) is refused with 1221 "Incorrect usage of
  DEFAULT and generated column", as in MySQL 8.4. `MODIFY` turns a STORED
  generated column into an ordinary column (values kept) and an ordinary
  column into a STORED generated one (computed), as MySQL does; only
  VIRTUAL columns refuse it (3106).

- `ALTER TABLE ... MODIFY` from DATE/DATETIME/TIMESTAMP/TIME to a numeric
  type converts each value to its number, as MySQL 8.4 does: '2024-03-04'
  becomes 20240304, '-10:20:30' becomes -102030, and a value too large for
  the new type fails with 1264. The text was read as a string, so the
  statement failed with 1265.

- CHECK constraints and generated columns that name a column the table
  lacks are refused as in MySQL 8.4: 3820 for a table CHECK of CREATE
  TABLE, 3813 for a column-level CHECK that names another column, 1054
  for ALTER TABLE ADD CHECK and for generated column expressions. They
  were accepted and then failed every write. `ALTER COLUMN c SET/DROP
  DEFAULT` of a column a generated column reads is allowed (it was 3108).

- `ALTER TABLE t DROP INDEX k` and `DROP INDEX k ON t` fail with 1091 when
  `t` has no index `k`, as in MySQL. Index names are catalog-wide, and the
  statement used to find another table's index named `k` and drop it,
  which removed that table's index (and its UNIQUE constraint) instead.

- SHOW CREATE TABLE and `information_schema.COLUMNS.COLUMN_DEFAULT` show
  literal defaults of DATE/DATETIME/TIMESTAMP/TIME/YEAR columns as the
  column stores them, as MySQL 8.4 does: `DATE DEFAULT '2024-1-2'` is
  `'2024-01-02'`, `TIME(2) DEFAULT '10:00:00'` is `'10:00:00.00'`, `YEAR
  DEFAULT 24` is `'2024'`, `TIMESTAMP(1)` defaults are rounded to the
  precision. They were shown as written, so schema diff tools reported
  changes on every run.

- **CHAR() of values past BIGINT writes their low 32 bits.**
  `CHAR(18446744073709551615)` and `CHAR(9223372036854775807)` were 0x00; as
  in MySQL they are 0xFFFFFFFF.

- **SIN/COS/TAN/COT of huge arguments are correctly rounded.** Arguments
  past 2^20 went through Go's math package, a few units in the last place
  off glibc (MySQL's libm): COS(-9223372036854775808) was 0.0118000765128003,
  it is 0.011800076512800236.

- **BIGINT UNSIGNED % DECIMAL is exact; TIMEDIFF reads a time before junk;
  SEC_TO_TIME of a DOUBLE has six fractional digits.** As in MySQL:
  `18446744073709551615 % -0.75` is 0.00 (it was 0.25 through float64),
  `TIMEDIFF('10:30:00', '12x')` is 10:29:48 (NULL) and `SEC_TO_TIME(1e3)` is
  00:16:40.000000.

- **CAST of a TIME value to DATETIME is on today's date; FROM_UNIXTIME
  keeps its argument's decimals.** `CAST(time_col AS DATETIME)` is
  CURRENT_DATE plus the time, as in MySQL (it became NULL with the previous
  change), and `FROM_UNIXTIME(1703980800.000)` and
  `FROM_UNIXTIME(UNIX_TIMESTAMP(datetime3_col))` keep three fractional
  digits. `18446744073709551615 * 1.0` stays exact.

- **Text columns refuse bytes that are not UTF-8.** As in MySQL, writing
  0xFF (a hex literal, a binary parameter, CONCAT of one) to a CHAR, VARCHAR
  or TEXT column fails with 1366 "Incorrect string value: '\xFF\xFEdefg...'
  for column 'c' at row 1" (it was stored as given); a non-strict session
  keeps the text before the bad bytes with a warning. Binary columns are
  unchanged. A DOUBLE parameter written to a BOOLEAN column rounds half to
  even (2.5 is 2), as for other integer columns.

- **TIME columns store '' as 00:00:00 and refuse a date alone.** As in MySQL
  8.4 strict mode, an empty text (what PHP forms send for an empty time) and
  a number with an exponent are stored as 00:00:00 in a TIME column (they
  were error 1292), and a date without a time ('2024-02-29') is refused (it
  was stored as 00:00:00).

- **FORMAT reads hex literals and temporal values as numbers.**
  `FORMAT(0x616263, 0)` was 0 and `FORMAT(DATE '2024-01-02', 0)` 2,024; as in
  MySQL they are 6,382,179 and 20,240,102.

- **BIT_COUNT and bit operators read values past BIGINT; % with text is
  DOUBLE.** `BIT_COUNT(18446744073709551615)` was 1 and
  `'18446744073709551615' | 0` was 9223372036854775807; as in MySQL they
  are 64 and 18446744073709551615. `' 5 ' % 3.14159` is MySQL's DOUBLE
  1.8584100000000001 (it was the exact DECIMAL remainder 1.85841).

- **Values written to columns of another type are converted as in MySQL.**
  Found by writing 50 values into 29 column types on both servers: numbers
  written to BINARY/VARBINARY/BLOB columns are stored as their text (they
  were stored as numbers, without size checks or BINARY padding); numbers
  past BIGINT and TRUE written to DATE/DATETIME/TIMESTAMP/TIME columns are
  read as date numbers (they were stored as given); a number past BIGINT is
  too long for VARCHAR(4) and no SET member; hex into BOOLEAN is a number;
  an ENUM value is stored as its declared member ('A' into ENUM('a','b') is
  'a', it kept 'A'), and 1.9 into an ENUM/SET names the first member; a
  text whose leading number is out of the integer type's range is 1264.

- **The handshake's collation is the session's collation_connection.** As
  in MySQL, the collation a client announces when it connects (go-sql-driver:
  utf8mb4_general_ci, MySQL 8 clients: utf8mb4_0900_ai_ci) is reported by
  @@collation_connection, and string literals and placeholders compare under
  it (`'ß' = 's'` is true under general_ci). It was the server default for
  every client. Column comparisons keep the column's collation.

- **REGEXP_REPLACE reads number arguments as text.** `REGEXP_REPLACE(123,
  'a', 'x')` returned '' and a number pattern failed with "Illegal argument
  to a regular expression"; as in MySQL they are read as their text (123).

- **Zero-day date numbers behave as in MySQL.** A whole DOUBLE is a date
  number like an integer (`DAY(1e3)` is 0 and `MONTH(1e3)` is 10, the date
  2000-10-00; they were NULL), and a zero-day date with a month has a
  MONTHNAME and a LAST_DAY (`LAST_DAY('2024-02-00')` is 2024-02-29).

- **Time functions read a time before trailing junk; ADDDATE(d, n) rounds
  n.** As in MySQL, `TIME('10:30x')` is 10:30:00, `HOUR('1:2:3abc')` 1 and
  `TIME_TO_SEC('5 x')` 5 (they were NULL); a TIME column still refuses such
  text. `ADDDATE('2024-01-01', 1.5)` adds 2 days (it truncated to 1) and a
  text date-time keeps six fractional digits, like the INTERVAL form.
  `SEC_TO_TIME` clamps at 838:59:59 (it wrapped), `TIME('12e5')` is NULL and
  `DATE(FALSE)` is NULL like `DATE(0)`.

- **ROUND/TRUNCATE/FLOOR/CEIL/ABS of BIGINT UNSIGNED values are exact.**
  Values past 2^63 went through float64: `ROUND(18446744073709551615)` was
  -9223372036854776000 and FLOOR/CEIL/ABS lost digits. They are exact now,
  and rounding past 2^64-1 is 1690, as in MySQL. `MICROSECOND(0.1)` reads
  the number as a TIME (100000; it was 0).

- **SEC_TO_TIME reads text; FORMAT's negative decimals are 0 for text.**
  `SEC_TO_TIME('12x')` was NULL; as in MySQL it is 00:00:12.000000 (text
  by its leading number, six fractional digits). `FORMAT('2024', -1)` was
  2,020; negative decimals mean 0, so it is 2,024.

- **BIGINT UNSIGNED values are true in logical operators, and a time alone
  is no date.** `18446744073709551615 AND 1` was 0 and `NOT
  18446744073709551615` 1. `DATE('10:30:00')`, `DAY('10:30:00')`, `CAST('10:30:00'
  AS DATETIME)` and similar date functions read a time-only text as
  0000-01-01; they are NULL, as in MySQL (TIME functions are unchanged).

- **Time and unit function edge cases match MySQL.** RADIANS/DEGREES no
  longer differ in the last bit; DAY(FALSE)/MONTH(FALSE) are 0 (the zero
  date); a TIME text with an exponent ('-3.5e1') is no time (MINUTE and
  TIME_TO_SEC give NULL, they read 8 seconds); MICROSECOND('abc') is NULL
  (it was 0); TIME('10:00:00.123456789') rounds to .123457 (it truncated).

- **Text arithmetic past BIGINT is DOUBLE; numeric seconds round to
  microseconds.** `'2024-02-29' + 9223372036854775807` and
  `'5' * 9223372036854775807` failed with 1690; with a text operand MySQL
  computes a DOUBLE (9.223372036854778e18). `ADDTIME(TIME '00:00:05',
  3.14159)` was 00:00:08.141589 (the float fraction was truncated); it is
  00:00:08.14159.

- **MOD() reads text by its leading number; DOUBLE arithmetic with BIGINT
  UNSIGNED values is DOUBLE.** `MOD('2024-02-29', 7)` and `MOD('abc', 2)`
  failed with "MOD requires numeric arguments"; as with the `%` operator
  (and MySQL) they are 1 and 0. `1e3 - 18446744073709551615` failed with
  1690; it is the DOUBLE -1.8446744073709552e19.

- **ORDER BY <indexed text column> DESC LIMIT n returns tied rows in
  MySQL's order.** Values equal under the column's collation ('x', 'X') came
  out in ascending key order; as in MySQL's backward index scan they now
  come in descending key order.

- **ZEROFILL columns follow MySQL.** `ZEROFILL` was ignored, leaving a
  signed column. It now implies UNSIGNED (a negative value is 1264), SHOW
  CREATE TABLE and information_schema report `int(10) unsigned zerofill`
  (the type's display width by default), and the MySQL protocol pads text
  results with zeros (`0000000042`, DECIMAL(6,2) `0001.50`) and sets the
  ZEROFILL flag. Columns created before keep their signed type.

- **TABLE and VALUES take part in set operations.** `TABLE a UNION TABLE b`,
  `VALUES ROW(...) UNION SELECT ...` and `SELECT ... INTERSECT TABLE t` were
  syntax errors; they work as in MySQL 8.4, at the top level and in derived
  tables.

- **SHOW SCHEMAS works, and SHOW TABLES/DATABASES LIKE name their column
  as MySQL does.** `SHOW SCHEMAS [LIKE | WHERE]` was a syntax error; it is
  SHOW DATABASES. With a LIKE pattern the first column is now
  `Tables_in_db (pattern)` / `Database (pattern)`, as in MySQL.

- **Placeholders in SUBSTRING/MID/TRIM no longer shift later ones.** A
  statement such as `SELECT ?, SUBSTRING(?, ?, ?)` (or LEFT(?, n) followed by
  SUBSTRING(?, ?, ?)) failed with "placeholder index out of range": the
  parser's look-ahead for `SUBSTRING(x FROM y)` and `TRIM(x FROM y)` numbered
  the placeholders it read before backtracking.

- **Row comparisons with a subquery work.** `(a, b) = (SELECT x, y ...)` and
  `<>`, `<`, `<=`, `>`, `>=` (the subquery on either side, correlated or
  not) were a syntax error; as in MySQL, the subquery's single row is
  compared like a row constructor, NULL when it returns no row and error
  1242 with more than one.

- **ROUND of STD/STDDEV/VARIANCE results rounds half to even.** These
  aggregates are DOUBLE in MySQL, so `ROUND(VAR_SAMP(x), 4)` of 306.28125
  is 306.2812; CobaltDB rounded half away from zero (306.2813). The same
  holds for them and for SUM/AVG/LAG/FIRST_VALUE of a DOUBLE column used as
  window functions.

- **Foreign keys need comparable column types, and DROP COLUMN follows
  MySQL.** As in MySQL 8.4, a foreign key whose columns differ from the
  referenced ones in integer size or sign, character set or collation, or
  kind (DATE vs DATETIME, FLOAT vs DOUBLE, VARCHAR vs ENUM) is refused with
  3780 at CREATE TABLE, ALTER TABLE ADD FOREIGN KEY and MODIFY/CHANGE of
  either side, also with FOREIGN_KEY_CHECKS=0. ALTER TABLE DROP COLUMN now
  keeps a multi-column index over its other columns instead of dropping it
  (a UNIQUE key whose remaining columns repeat fails the ALTER with 1062),
  refuses to drop a table's last column (1090) and reports a referenced
  primary key column with 1829 naming the foreign key.

- **A column a CHECK constraint reads can no longer be renamed.** As in
  MySQL 8.4, `ALTER TABLE ... RENAME COLUMN` and `CHANGE` to another name
  fail with 3959 ("Check constraint 'c' uses column 'x', hence column cannot
  be dropped or renamed.") while a declared CHECK, the column's own
  included, reads the column; CobaltDB rewrote the constraint instead. Drop
  the constraint, rename, and add it back.

- **An INT PRIMARY KEY without AUTO_INCREMENT no longer generates values
  over the MySQL protocol.** MySQL refuses an INSERT that leaves such a key
  out (1364 "Field 'id' doesn't have a default value") or gives it NULL
  (1048), and a non-strict session stores the implicit default 0; CobaltDB
  numbered the row like SQLite's INTEGER PRIMARY KEY. The embedded API keeps
  the row-id behavior. Declare the column AUTO_INCREMENT to have keys
  generated over the MySQL protocol.
- sql_mode NO_UNSIGNED_SUBTRACTION makes a subtraction with an UNSIGNED
  operand signed (`CAST(1 AS UNSIGNED) - 2` is -1, not 1690), and
  TIME_TRUNCATE_FRACTIONAL cuts fractional seconds written to TIME,
  DATETIME and TIMESTAMP columns instead of rounding them, as in MySQL
  (both modes were accepted and ignored).
- sql_mode NO_BACKSLASH_ESCAPES is honored: a backslash in a string
  literal is itself and LIKE has no default escape character, and the
  MySQL protocol reports the mode in its status flags
  (SERVER_STATUS_NO_BACKSLASH_ESCAPES), so clients escape quotes by
  doubling them. The mode was accepted and ignored.
- `WEEK(date)` without a mode uses the session's `@@default_week_format`,
  as in MySQL (it always used mode 0); `VALIDATE_PASSWORD_STRENGTH`
  exists and is 0, as in a MySQL server without the validate_password
  component.
- Writing a date-time with a non-zero time to a DATE column (INSERT,
  UPDATE, ALTER TABLE MODIFY) records MySQL's Note 1292 "Incorrect date
  value: '...' for column 'd' at row N"; UPDATE and MODIFY conversion
  warnings and errors name the row they are about (they all said row 1).
- `@@character_set_system` is utf8mb3, as MySQL 8.4 reports it (it was
  utf8), and `@@character_set_filesystem` (binary) exists.
- String parameters of prepared statements take the DECIMAL type MySQL
  derives for them: in arithmetic when the text is no non-negative
  BIGINT ('2.5', '-3') or the other operand is a decimal literal, and in
  ROUND/TRUNCATE and CAST AS SIGNED (`? + 1` with '2.5' is
  3.500000000000000000000000000000, `ROUND(?, 1)` of '2.25' is 2.3,
  `CAST(? AS SIGNED)` of '3.7' is 4); ABS/CEIL/FLOOR read them as DOUBLEs.
- PI()'s six decimals carry through arithmetic as in MySQL: `PI() + 0` is
  3.141593, `PI() * 2` 6.283185, `PI() / 2` 1.5707963268 (in results and
  string contexts); an exponent literal or DOUBLE function drops them.
  FORMAT rounds exactly on the value's decimal digits: `FORMAT(1.5, 30)`
  no longer ends in binary noise (...0000200000000000000).
- Unaliased expression columns of a derived table, CTE or view are named
  after their text, as in MySQL: `SELECT * FROM (SELECT id + 1, 'x') t`
  and a view over the same select have the columns `id + 1` and `x`
  (they were `expr`, `UPPER()` or `column_N`, so clients reading
  `SELECT *` by name and references like t.`id + 1` failed).
- A set operation column of string literals compares under the
  connection's collation: `'a' UNION 'A'` is one row under a
  case-insensitive default collation, as in MySQL (it was two).
- A UNION/INTERSECT/EXCEPT column with text on one side and numbers on
  the other is a string column, as in MySQL: `SELECT id ... UNION SELECT
  name ...` de-duplicates 1 and '1' (they were two rows), and a DECIMAL
  side keeps its scale ('1.50', not 1.5); derived tables and CTEs too.
- `RENAME TABLE a TO b, nope TO c` fails naming the missing table
  ('nope'), as MySQL's 1146 does; it named the first table.
- A CREATE TABLE key, full-text key or foreign key on a column the table
  lacks is MySQL's 1072 "Key column 'c' doesn't exist in table" (it was
  1105 with the engine's text).
- `FROM_UNIXTIME` of a string (a literal or a text column) has six
  fractional digits, as in MySQL, also when the text has no fraction
  (`FROM_UNIXTIME('1700000000')` is '2023-11-14 22:13:20.000000').
- An IF or CASE select item is written with the scale of the branch
  that produced the row's value, as MySQL prints it: `IF(paid, amount,
  0)` is '10.50' for a DECIMAL(8,2) amount and '0' otherwise, `CASE WHEN
  x THEN 1 ELSE 2.50 END` is '2.50' (trailing zeros were lost). A DOUBLE
  branch keeps the result a DOUBLE.
- A DECIMAL value past float64's digits substituted into HAVING (an
  aggregate such as `SUM(d)` of a `DECIMAL(30,2)`, or its alias) keeps
  its value; it became 0, so `HAVING SUM(d) > 100` dropped the group.
- A row a BEFORE INSERT trigger refuses (SIGNAL or an error) gives its
  AUTO_INCREMENT value back, as in MySQL, where the row was never
  written: the next row takes it (it was lost).
- A join of a text column with a number column compares as numbers, as
  in MySQL: `' 1'`, `'1abc'` and `'1.0'` match 1 and `'abc'` matches 0.
  The hash join keyed text by its exact form and lost those rows (a LEFT
  JOIN padded them with NULLs).
- Date arithmetic with INTERVAL shows MySQL's fractional digits: a
  DATE/DATETIME/TIMESTAMP operand keeps the larger of its own and the
  interval's decimals (6 for MICROSECOND units, the amount's decimals for
  SECOND, where a string amount counts 6: `datetime_col + INTERVAL '1'
  SECOND` shows six digits, `+ INTERVAL 1.5 SECOND` one), and a string
  operand gives six digits when the result has microseconds and none
  otherwise (`'2024-01-01 00:00:00.123' + INTERVAL 1 SECOND` is
  '2024-01-01 00:00:01.123000').
- A string parameter of a prepared statement that is an operand of
  arithmetic (`+ - * / % DIV MOD`) is read as an integer when its text is
  a non-negative BIGINT, as MySQL 8.4 types it: `? + 1` with '5' is the
  BIGINT 6 (clients that send every parameter as a string, such as PHP's
  PDO, got the DOUBLE 6). COM_STMT_PREPARE syntax errors are 1064 near
  the token, as in the text protocol (they were 1105 "unexpected token").
- Window function arguments follow MySQL's grammar: NTILE's bucket count
  and LAG/LEAD's offset must be an unsigned integer literal, a
  placeholder or a variable (`NTILE(-1)`, `LAG(v, 1.5)`, `LAG(v, ? + 1)`
  are 1064), and `NTILE(0)`, an offset past BIGINT and an `NTH_VALUE` row
  number that is no constant positive integer are 1210 "Incorrect
  arguments to ntile" (they evaluated to NULL). `LIKE ... ESCAPE` of more
  than one character is 1210 "Incorrect arguments to ESCAPE".
- AUTO_INCREMENT values follow InnoDB's reservations (lock mode 2): a
  multi-row `INSERT ... VALUES` reserves one value per row when it
  generates its first one, so a statement that fails after that uses up
  the rest, and `INSERT ... SELECT` / `REPLACE ... SELECT` reserve
  batches of 1, 2, 4, ... values, so two inserted rows use up three ids.
  Ids after such statements now match MySQL's (they had no gaps).
- `TRIM`, `LTRIM` and `RTRIM` remove spaces only, as MySQL does: tabs,
  newlines and carriage returns stay (they were trimmed too).
  `LN`/`LOG`/`LOG2`/`LOG10` of a value that is not positive (or `LOG` of
  base 1) are NULL with MySQL's warning 3020 "Invalid argument for
  logarithm", and fail with 3020 (SQLSTATE 2201E) in a strict data change
  (they were a silent NULL).
- Calendar functions follow MySQL 8.4: `PERIOD_ADD`/`PERIOD_DIFF` refuse
  a period that is not positive or whose month part is 0 or past 12 with
  1210 "Incorrect arguments to period_add" (they computed a date) and
  round fractional arguments; `FIELD` compares as numbers once an argument
  is a number (`FIELD(2, '2x')` is 1, an ENUM is its position) and as
  strings only when every argument is one; `TIME_FORMAT` writes zero date
  parts for %Y %y %m %c %d %e and is NULL for names and week or day
  numbers; year 0 is no leap year, as in MySQL's calendar (`TO_DAYS`,
  `DAYOFYEAR`, `DAYOFWEEK`, `WEEKDAY`, `DAYNAME`, `DATEDIFF`, `LAST_DAY`,
  `DATE_FORMAT` names, and '0000-02-29' is refused); `QUARTER` and
  `HOUR`/`MINUTE`/`SECOND` read zero dates; date numbers with a zero part
  (`YEAR(20240005)`, `YEAR(0)`) give their parts; a number past TIME's
  range is read as a date-time when long enough (`HOUR(20240501101112)`
  is 10, it was 32357) and is NULL otherwise.
- A multi-table UPDATE with ORDER BY or LIMIT is MySQL's 1221 "Incorrect
  usage of UPDATE and ORDER BY" / "... and LIMIT" (it was a 1064 syntax
  error at the clause).
- `UNIX_TIMESTAMP(?)` of a prepared statement's parameter is a
  DECIMAL(17,6), as MySQL types it (it was a DOUBLE, which binary results
  printed as 1.7040672005e+09), and UNIX_TIMESTAMP's DECIMAL results carry
  MySQL's precision (11 integer digits and the scale).
- ABS of BIGINT's smallest value is error 1690 as in MySQL (it was the
  double 9.223372036854776e18), and BIGINT UNSIGNED overflow messages name
  the expression as MySQL prints it (`'(cast(0 as unsigned) - 1)'`; they
  wrote the operands' values, `'(0 - 1)'`).
- SHOW CREATE PROCEDURE/FUNCTION of a routine that does not exist is
  MySQL's 1305 "PROCEDURE p does not exist" without the schema (DROP and
  CALL name it); the procedure form was 1105.
- Recursive CTEs follow MySQL's member rules: several anchor and
  recursive members are allowed (a second recursive member failed with
  "recursive CTE anchor must be a SELECT statement"), LIMIT/OFFSET over
  the UNION stop the recursion once enough rows exist (they ran to the
  depth limit, 3636), and ORDER BY over the UNION (1235) and a recursive
  member with aggregates, GROUP BY or window functions (3575) are
  refused.
- A DECIMAL wider than BIGINT stays exact in arithmetic, as in MySQL:
  `CAST(x AS DECIMAL(30,0)) * n`, a DECIMAL(30,0) column past BIGINT
  (`v * 10`) and a recursive CTE computing 25! with a DECIMAL(30,0)
  anchor failed with 1690 "BIGINT value is out of range". A subquery may
  start with WITH (`x IN (WITH c AS (...) SELECT ...)`, scalar and EXISTS
  subqueries; it was a syntax error).
- Functions that always return a binary string (UNHEX, FROM_BASE64,
  UUID_TO_BIN, INET6_ATON, AES_ENCRYPT/AES_DECRYPT, RANDOM_BYTES,
  COMPRESS/UNCOMPRESS) are typed VARBINARY (or LONGBLOB) as in MySQL, so
  drivers return bytes; UNHEX and FROM_BASE64 were VARCHAR. STR_TO_DATE
  with a constant format has the format's type (DATE, TIME or DATETIME,
  with six fractional digits for %f) even when every value is NULL.
- Bit operators (`| & ^ << >> ~`), BIT_COUNT and the BIT_AND/OR/XOR
  aggregates read their operands as MySQL does: text by its leading
  integer (`'2.5' | 0` was 3, `'1e2' | 0` 100), a DECIMAL rounded half
  away from zero and a DOUBLE half to even (`2.5e0 | 0` was 3).
  BIT_COUNT of a hex or bit literal counts its number (`BIT_COUNT(0x0F)`
  was NULL), and AVG of a BIT column is a DECIMAL of scale 4.
- Integer parameters of string and rounding functions (LEFT, RIGHT,
  SUBSTRING/MID, REPEAT, LPAD/RPAD, SPACE, INSERT, LOCATE, ELT,
  SUBSTRING_INDEX, MAKE_SET and ROUND/TRUNCATE's digits) are read as
  MySQL reads them: a DECIMAL rounds half away from zero, a DOUBLE half
  to even, a string is its leading integer. They were truncated
  (`LEFT('abcd', 1.5)` was 'a', `ELT(1.5, 'a', 'b')` 'a') or, for some
  strings, rounded (`MID('abcd', '2.5', 1)` was 'c'), and ROUND/TRUNCATE
  with such digits got the wrong scale (`ROUND(1.2345, '2.9')` printed
  1.2300).
- A value an ENUM or UNSIGNED column refuses in a multi-row INSERT (or
  INSERT ... SELECT) is reported with its row, as MySQL words it ("Data
  truncated for column 'e' at row 3"); row 1 was named for every row.
- MySQL protocol sessions refuse an UPDATE, DELETE or INSERT ... VALUES
  whose subquery reads the table the statement changes, as MySQL does
  (1093 "You can't specify target table 't' for update in FROM clause");
  reading it through a derived table, `(SELECT ... FROM (SELECT ... FROM
  t) d)`, stays allowed, as does INSERT ... SELECT. Such statements ran,
  so an application developed against CobaltDB failed on MySQL. The
  embedded API keeps allowing them (SQLite and PostgreSQL do).
- A bad regular expression is reported with the ICU error MySQL sends
  (3685-3697, 3887: "Mismatched parenthesis in regular expression.",
  "Syntax error in regular expression on line 1, character N.", ...);
  they were 1105 "invalid regex pattern: error parsing regexp: ...". An
  empty pattern is refused (3685; `REGEXP_REPLACE('abc', '', '-')` gave
  -a-b-c-), as is a `{` that starts no interval (`'a{x'`, 3692; it
  matched literally). A position before the subject is 1583 for
  REGEXP_SUBSTR and REGEXP_REPLACE, REGEXP_INSTR refuses a return_option
  other than 0 or 1, and an unknown match_type is "Incorrect arguments to
  regexp_like" (and the other functions' names), as in MySQL.
- `UNIX_TIMESTAMP` keeps its argument's fraction rounded to six digits
  (`UNIX_TIMESTAMP('2024-01-01 00:00:00.123456789')` dropped the whole
  fraction), reads a date-time number with a fraction (it was NULL), is
  0 for text that names no date-time (it was NULL), and a constant
  argument types the result as MySQL does: a DECIMAL with the written
  fraction (six decimals for text that is no date-time) or a BIGINT, not
  a DOUBLE (binary results printed 1.7040672005e+09). Date and time
  functions read the delimited date-time a text starts with when junk
  follows it (`DATE('2024-01-01x')` and `TIMESTAMP('2024-01-01 12:3x')`
  were NULL); compact digits followed by junk stay no date.
- Table options storage does not use are kept and echoed as MySQL does:
  MIN_ROWS, MAX_ROWS, AVG_ROW_LENGTH, PACK_KEYS, STATS_PERSISTENT,
  STATS_AUTO_RECALC, STATS_SAMPLE_PAGES, CHECKSUM, DELAY_KEY_WRITE,
  KEY_BLOCK_SIZE and COMPRESSION appear in SHOW CREATE TABLE and
  information_schema.TABLES.CREATE_OPTIONS (in MySQL's orders, zeros and
  DEFAULT left out), ALTER TABLE changes them and ROW_FORMAT (it dropped
  `ALTER TABLE t ROW_FORMAT=DYNAMIC`), and CREATE TABLE ... LIKE copies
  them; only ROW_FORMAT was kept before, and only by CREATE TABLE.
- JSON text that does not parse is reported as MySQL does: error 3141
  "Invalid JSON text in argument N to function f: "<reason>" at position
  P." with RapidJSON's reason and position for every JSON function and
  `CAST(... AS JSON)` (the engine sent Go's decoder messages, and
  JSON_EXTRACT, JSON_KEYS and JSON_TYPE sent them as error 1105), and
  3140 "Invalid JSON text: ... in value for column 't.c'." for a JSON
  column. `JSON_VALUE` without an ON ERROR clause is NULL for such a
  document (NULL ON ERROR, MySQL's default; it was an error).
- A string holding a number past DOUBLE's range is the largest double
  of its sign in a number context, as in MySQL: `'1e400' + 0` failed with
  "cannot add non-numeric values" and `CAST('1e400' AS DOUBLE)` was 0;
  one below the range ('1e-400') is 0. Written to a number column it is
  out of range: error 1264 in strict mode (it was 1265 for DOUBLE and
  1366 for integer columns), the column's limit with a 1264 warning
  otherwise. MySQL protocol errors of INSERT value expressions and
  INSERT ... SELECT no longer carry the engine's "failed to evaluate
  value for column 'c': " / "INSERT...SELECT failed: " prefixes.
- `STR_TO_DATE` follows MySQL's parser: spaces in the input are skipped
  (`STR_TO_DATE('May 1, 2013', '%M %d,%Y')` was NULL), a separator must
  match the format's exactly (`'2024/01/02'` no longer matches
  `'%Y-%m-%d'`), week formats give dates (`'%X%V %W'`, `'%x%v-%w'`, `%U`/`%u`
  with `%Y`; they were NULL), `%Y` of one or two digits maps the year
  (`'24-1-2'` is 2024-01-02), `%h` of 12 is midnight without `%p`, `%r`
  needs seconds, `%b` takes abbreviations only, `%f` gives six fractional
  digits, and `%.`, `%@`, `%#` skip punctuation, letters and digits. A
  date with a zero part is NULL under the session's NO_ZERO_IN_DATE /
  NO_ZERO_DATE, which MySQL's default sql_mode (and code without a
  session) has: `STR_TO_DATE('2024-05', '%Y-%m')` is NULL unless sql_mode
  lacks them.
- `FORMAT` of a DOUBLE (an exponent literal, a FLOAT/DOUBLE column, a
  DOUBLE function, a string) rounds half to even as MySQL does
  (`FORMAT(2.5e0, 0)` is 2, it was 3), writes the value's shortest digits
  padded with zeros (`FORMAT(1.5e30, 2)` printed the binary value's
  1,499,999,999,999,999,889,089,448,902,656.00), keeps the sign of a
  value rounded to zero from below (`FORMAT(-0.4e0, 0)` is -0), and keeps
  a value too large to scale (`FORMAT(1e308, 2)` printed +Inf).
  `CONV('', 10, 2)` is NULL (it was 0).
- A CHECK or DEFAULT expression that has no SQL text which reads back
  (MATCH ... AGAINST, a vector literal) is refused when the table is
  created or the check added; it was stored as text the next open could
  not parse.
- DEFAULT (expr) refuses what MySQL refuses: subqueries (3769), stored
  functions (3770), aggregates (1111) and window functions (3593). A
  DEFAULT with a subquery was stored as text that does not parse, so the
  database failed to open. Such a default (and a column CHECK) written by
  an earlier version now loads with a warning, the default dropped and
  the check unenforced; other unparsable stored expressions still fail
  the open as corruption.
- CHECK constraints and generated columns refuse what MySQL refuses:
  non-deterministic or session-dependent builtins (NOW, CURDATE, RAND,
  UUID, USER, VERSION, ...: 3814 / 3763), stored functions, subqueries
  (3815 / 3102), aggregates (1111) and window functions (3593). They were
  accepted; a CHECK with a subquery was stored as text that does not parse,
  so the database could no longer be opened. Such a stored check from an
  earlier version now loads as NOT ENFORCED with a warning in the log
  instead of failing the open, and cannot be enforced again.
- Window functions take MySQL's null treatment syntax: NTH_VALUE(...)
  FROM FIRST and RESPECT NULLS (on LAG, LEAD, FIRST_VALUE, LAST_VALUE and
  NTH_VALUE) parse as the defaults they are, while FROM LAST, IGNORE
  NULLS and GROUPS frames are error 1235 "This version of MySQL doesn't
  yet support '...'", as in MySQL (they were syntax errors).
- JSON paths follow MySQL 8.4's grammar: `$.` (which returned the whole
  document), `$.a.`, `$**`, `$.a b`, `$.a[-1]`, `$.a-b` and the bracket
  member forms `$["k"]` / `$['k']` are refused, whitespace between legs
  is accepted (`$ .a`, `$.a[ last - 1 ]`), `**` may follow a member
  (`$.a**[1]`), and `$[*]` of a non-array matches nothing. Invalid paths
  are 3143 worded as MySQL words them ("Invalid JSON path expression. The
  error is around character position N.").
- CAST of a DATE, DATETIME, TIMESTAMP or TIME value AS JSON gives the
  JSON value MySQL writes ("2024-01-05 10:00:00.000000"); it failed with
  3141. JSON_UNQUOTE returns text that starts with a quote but does not
  end with one unchanged, as MySQL does (it was an error), and reports an
  invalid quoted string as MySQL's 3141 (json_unquote, with the reason
  and position).
- YEAR and BIT columns are unsigned in arithmetic, as in MySQL: `y + 1`
  and `b + 0` are BIGINT UNSIGNED, and a negative result such as
  `y - 3000` is error 1690 (it returned -1099). A temporal value + 0 is
  a DECIMAL of its digits in result metadata (DATETIME(6) + 0 is
  DECIMAL(21,6), TIME(3) + 0 DECIMAL(11,3); they were DECIMAL(65,s)).
- Session transaction access modes follow MySQL: SET SESSION TRANSACTION
  READ ONLY and SET transaction_read_only = 1 make later writes fail with
  1792 (they were ignored, so writes went through; JDBC's
  setReadOnly(true) sends the first), SET TRANSACTION READ ONLY applies
  until the next transaction ends and is error 1568 inside one, START
  TRANSACTION READ WRITE overrides a read-only session, and temporary
  tables stay writable in read-only transactions.
- Syntax errors (1064) are worded as MySQL words them: "You have an error
  in your SQL syntax; check the manual that corresponds to your MySQL
  server version for the right syntax to use near '...' at line N", with
  the statement text from where parsing failed (they were the parser's
  own "parse error: ..." texts). Errors for forms CobaltDB does not
  support keep saying so. The parser no longer reads a stray comma as a
  column (`SELECT a,, b` and `SELECT ,a` ran) and refuses `SET WHERE` in
  UPDATE.
- A single-table SELECT reports an unknown column qualified by its table
  before reading rows (`WHERE t.nope = 1` or `ORDER BY t.nope` on an empty
  table returned no rows), and error 1054 names the clause as MySQL does:
  'where clause', 'field list', 'group statement', 'having clause',
  'order clause' (a bare name in WHERE was reported in 'field list').
  The engine's error text for these is now MySQL's ("Unknown column 'x'
  in '...'") rather than "column not found: x".
- INSERT into a view that cannot take it is error 1471 "not
  insertable-into" (it was 1288), and DELETE from a join view 1395, as in
  MySQL.
- ALTER TABLE ... ADD FOREIGN KEY checked deleted rows too: a child row
  deleted before the ALTER (still in the tree as a tombstone) made it fail
  with 1452. A real violation is now worded as MySQL's 1452 ("Cannot add
  or update a child row: a foreign key constraint fails (...)").
- Date arithmetic covers MySQL's whole date range: DATEDIFF and
  TIMESTAMPDIFF were computed through a 292-year time span, so
  DATEDIFF('9999-12-31', '1970-01-01') returned 106751 instead of 2932896
  (TIMESTAMPDIFF SECOND/MICROSECOND/HOUR/DAY/WEEK alike). UNIX_TIMESTAMP
  returns 0 and FROM_UNIXTIME NULL past 3001-01-18 23:59:59 UTC, and TIME
  + INTERVAL past 838:59:59 is NULL with warning 1441 (it was clamped to
  838:59:59), as in MySQL.
- A DOUBLE overflow in + - * / names the operation in error 1690:
  `DOUBLE value is out of range in '(1e308 * 10)'`.
- CREATE TABLE refuses column definitions MySQL refuses: a second
  primary key (`a INT PRIMARY KEY, b INT PRIMARY KEY` or two PRIMARY KEY
  clauses, 1068; they were merged into one composite key, which let
  duplicate values of either column in), VARCHAR longer than its character
  set allows (16383 for utf8mb4, 21845 for utf8mb3, 65535 for single-byte
  sets) and VARBINARY over 65535 (1074), FLOAT(p) over 53 (1063),
  DATETIME/TIMESTAMP/TIME precision over 6 (1426), BIT(0) (3013), BIT over
  64 and display widths over 255 (1439), and an ENUM or SET listing a
  member twice (1291, ignoring case under a _ci collation). ALTER TABLE
  applies the character set limit only to columns naming their own
  character set or collation.
- CREATE TABLE ... AS SELECT types string expressions as MySQL 8.4
  does: over 512 characters they are TEXT, and past 65,535 bytes LONGTEXT
  (CONCAT(text_col, 'x'), UPPER(text_col), IFNULL(text_col, ...)); such
  columns were text, which refused values over 64 KiB. Binary operands
  give BLOB/LONGBLOB, CAST(x AS BINARY) counts four bytes per character,
  and LEFT(varbinary_col, n) is VARBINARY(n) (it was BLOB). NOT NULL
  BINARY/VARBINARY expression columns get DEFAULT '' and TEXT ones none.
- Result metadata: MEDIUMINT columns are sent as MySQL's INT24 type (they
  were INT), hex and bit literals are VARBINARY and named as written
  (`X'41'`, not `A`), a window function over a named window is named
  `ROW_NUMBER() OVER w` (it was `ROW_NUMBER`), and IF/IFNULL/COALESCE/
  NULLIF/CASE over temporal columns keep their type when every value is
  NULL (over ENUM/SET columns they are VARCHAR of the display length; they
  went out as DOUBLE).
- TIMEDIFF keeps the wider argument's fractional digits:
  TIMEDIFF(time2_col, '01:00:00') is '-13:30:00.50', not '-13:30:00.5'.
- Error 1701 (TRUNCATE of a referenced table) names the referencing table
  with its database, as MySQL does.
- Result types follow MySQL for more expressions: ROW_NUMBER, RANK,
  DENSE_RANK and NTILE are BIGINT UNSIGNED and never NULL (COUNT(*) OVER
  too), LAG/LEAD/FIRST_VALUE/LAST_VALUE/NTH_VALUE and CASE keep their
  DECIMAL argument's precision (DECIMAL(8,2), not DECIMAL(65,2)), and
  FLOOR/CEIL of an integer or DECIMAL return integers (clients read
  FLOOR(price) as a DOUBLE). FLOOR/CEIL of a DOUBLE stay DOUBLE.
- DEFAULT(col) inside an INSERT ... VALUES expression (DEFAULT(a) + 1,
  CONCAT(DEFAULT(b), 'y')) is the column's default; it failed with
  "unknown function: DEFAULT".
- A DOUBLE value of exactly 1e15 or -1e15 reads back as a double (1e15
  in text, CONCAT and JSON, as MySQL writes it; rows decoded it as the
  integer 1000000000000000), JSON writes small doubles in fixed notation
  down to 1e-15 (JSON_ARRAY(1e-7) is [0.0000001]; it was [1e-7]) and
  whole DOUBLE values from 1e15 up in exponent form ([1e15]).
- More builtins have their argument counts checked at parse time
  (ROUND, LOG, CONCAT, ELT, FIELD, LOCATE, FORMAT, SUBSTRING, WEEK,
  FROM_UNIXTIME, USER, ...), with MySQL's 1582 or 1064. An unknown regexp
  match type is 1210 (it was 1105), and REGEXP_INSTR/SUBSTR/REPLACE read a
  string position or occurrence as its number (it was an error).
- MySQL builtins called with the wrong number of arguments are refused
  when the statement is parsed, as in MySQL: 1582 for native functions
  (ABS(1, 2) returned 1, ignoring the extra argument; LPAD('a', 5) failed
  with 1105 when run), 1064 for the ones MySQL's grammar spells out
  (LEFT, IF, REPLACE, NOW, ...). DATE/TIME with SQLite modifiers,
  LTRIM/RTRIM with a character list and JSON_TYPE with a path stay
  accepted. A stored expression
  (view, trigger, CHECK, DEFAULT) with such a call no longer parses.
- CAST/CONVERT to an unknown type (CAST(1 AS INTEGERX)) and LIMIT/OFFSET
  given a string are syntax errors (1064); the CAST returned its operand
  and the LIMIT failed when run (1105). A two-column IN/ANY/ALL subquery
  is 1241 "Operand should contain 1 column(s)" and a malformed
  UUID_TO_BIN/BIN_TO_UUID argument 1411 (both were 1105).
- A constant compared with a YEAR column is read as a year, as in MySQL:
  `y = 24` and `y = '24'` match 2024 and `y = '0'` matches 2000 (with or
  without an index, in COUNT(*) and in IN lists of strings); they matched
  nothing. The zero year reads as '0000' in string contexts (CONCAT,
  CAST AS CHAR, LENGTH, LIKE, GROUP_CONCAT); it was '0'.
- SELECT * over USING and NATURAL joins carries each column's declared
  type to clients (a DECIMAL(8,2) column after the common column went out
  untyped, 100 instead of 100.00).
- A BIGINT AUTO_INCREMENT column generates 9223372036854775807 (it was
  refused as out of range: the value went through a float64) and the next
  insert is then a duplicate key (1062), as in MySQL; a BIGINT UNSIGNED
  counter past 9223372036854775807 fails with MySQL's 1467 (it started
  over at 1). MySQL goes on numbering such a column up to 2^64-2.
- NULLIF(a, b) compares like `a = b`: under the operands' collation
  (NULLIF(ci_col, 'ABC') is NULL for 'abc') and with a string compared
  with a number as its leading number (NULLIF(0, 'abc') is NULL); it
  compared byte-wise and by type.
- CREATE TABLE t LIKE src names every copied CHECK t_chk_1, t_chk_2, ...
  in the order SHOW CREATE TABLE lists src's (named ones kept their
  names), and copies key part prefix lengths and DESC (they were
  dropped), as MySQL does.
- A user variable assigned a DOUBLE stays a DOUBLE (`SET @f = 1e3`, then
  `@f / 3` is 333.3333333333333; it was read back as an integer and
  divided as a DECIMAL), and the GROUP_CONCAT cut warning is MySQL's 1260
  naming the row whose value passed group_concat_max_len (it was 1105,
  always "Row 1").
- SHOW TRIGGERS lists a table's triggers by event (INSERT, UPDATE,
  DELETE), timing and action order, as MySQL does (it was creation order),
  and JSON_TABLE columns carry their declared types to clients (a
  DECIMAL(6,2) column is sent as 1.50).
- Result types follow MySQL for unsigned and binary expressions: + - * %
  DIV with an UNSIGNED integer operand and `CAST(x AS UNSIGNED)` are BIGINT
  UNSIGNED (drivers read them as unsigned), and `CAST(x AS BINARY)` and
  string functions of a binary operand (CONCAT(varbinary_col), ...) are
  binary strings (VARBINARY/BLOB), so drivers return bytes rather than
  decoded text. `CAST(x AS FLOAT)` is single precision (FLOAT type, 1690
  past float32's range).
- FLOAT columns are single precision, as in MySQL: values are stored as
  float32 (`f + 0` of 0.1 is 0.10000000149011612 and `f = 0.1` is false),
  a value past float32's range is 1264 (non-strict: the largest float),
  FLOAT(M,D)/DOUBLE(M,D) round to D decimals on write (1.005 in FLOAT(7,2)
  is 1.00; it was kept), and FLOAT values are written with six significant
  digits (`123457000`, `1.17549e-38`) on the wire and in string functions,
  with the MySQL FLOAT column type. Arithmetic on FLOAT(M,D)/DOUBLE(M,D)
  columns keeps their decimals (`g + 0` is 1.00), and their string
  conversions too (`CAST(g AS CHAR)` is '12.50'). Existing rows keep the
  values they were written with.
- VARBINARY(n) and BINARY(n) columns are described to clients as MySQL
  does ((VAR)STRING with the binary character set and n bytes; they were
  BLOBs), and TINY/MEDIUM/LONGBLOB carry their byte limits.
- `CAST(x AS DECIMAL(p,s))` has precision p in result metadata (it was 65).
- An AUTO_INCREMENT column must be the first column of a key, and a
  table may have only one (MySQL's 1075 "Incorrect table definition; there
  can be only one auto column and it must be defined as a key"), in CREATE
  TABLE and ALTER TABLE ADD/MODIFY/CHANGE; such definitions were accepted.
  AUTO_INCREMENT columns are NOT NULL, and MODIFY making a column
  AUTO_INCREMENT numbers its NULL and 0 values, as in MySQL.
- A table created under a dropped table's name no longer inherits its
  dead tuple count: information_schema TABLE_ROWS and SHOW INDEX
  Cardinality came out short.
- SIN, COS, TAN, COT, ASIN, ACOS, ATAN, ATAN2, EXP, LN, LOG, LOG2, LOG10
  and POW return MySQL's (glibc's) values: Go's math package was off by
  one unit in the last place for a large share of arguments (`TAN(1)` was
  1.557407724654902, MySQL's 1.5574077246549023). The functions are now
  computed in double-double arithmetic and rounded once, and LOG10 follows
  glibc's formula; a rare near-tie can still differ from glibc.
- `POW` of a negative base to a fractional power fails with 1690 "DOUBLE
  value is out of range", as in MySQL (it returned NULL).
- Doubles of 1e15 and more with digits after the point are written in
  fixed notation, as MySQL writes them (`1000000000000000.5`, it was
  `1.0000000000000005e15`); whole values keep the exponent form (`1e15`).
- A set operation over integer columns and literals has an integer type
  (the larger of the two, an integer literal counting as BIGINT), so
  `CREATE TABLE ... AS SELECT int_col UNION SELECT 2` makes a bigint column
  (it was text) and AVG over such a derived column is a DECIMAL with scale
  4 (1.6667, it was 1.6666666666666667).
- A transaction whose timeout has passed fails at COMMIT with
  ErrTxnTimeout even when its context's timer has not fired yet (under
  load an expired transaction could commit).
- A BIT(n) column read as a string (string functions, LIKE, CAST AS
  CHAR/BINARY, GROUP_CONCAT, an IF/CASE branch next to a string) is its
  big-endian bytes, as in MySQL: `CONCAT(b)` of `b'01000001'` is 'A' (it
  was '65'). Arithmetic, HEX(b) and comparisons with numbers are unchanged.
- A temporal expression (CAST AS DATE/DATETIME/TIME, DATE(), CURDATE(),
  `d + INTERVAL ...`) compared with a number compares as its number:
  `DATE('2024-01-01') = 20240101` is true (it compared the text as a
  string and was false).
- Interval arithmetic of days and shorter units that lands in year 0
  returns MySQL's zero date part: `DATE_SUB('0001-01-01', INTERVAL 1 DAY)`
  is '0000-00-00' (it was '0000-12-31').
- LOCATE with a start past the string's end returns 0, also for an empty
  substring (`LOCATE('', 'abc', 5)` was 4), and an empty substring is
  found at the start's byte offset + 1, as MySQL answers it.
- Result types: COALESCE/IFNULL with a DOUBLE (or string) argument is no
  longer DECIMAL-typed (`COALESCE(double_col, dec_col)` is DOUBLE in
  CREATE TABLE ... SELECT and on the wire, as in MySQL), and a window
  SUM/AVG/MIN/MAX of a DECIMAL has the aggregate's precision
  (`SUM(d) OVER ()` of DECIMAL(6,2) is DECIMAL(28,2), it was (65,2)).
- SUM and AVG of a DOUBLE/FLOAT column or a double expression use float
  arithmetic, as MySQL does: `SUM(x)` of 0.1 and 0.2 is
  0.30000000000000004 and `AVG` of them 0.15000000000000002, on grouped,
  ungrouped and window paths. They were rounded to the values' decimals
  (0.3), the treatment DECIMAL values keep.
- Non-strict writes to TIME and BIT columns warn as MySQL does: an
  unreadable TIME is 1265 and keeps the time the value starts with
  (`'12abc'` is 00:00:12, it was 00:00:00), a TIME written in full but out
  of range is 1264, and too many bits for BIT(n) is 1264 (they were 1292
  and 1265).
- JSON extractions keep MySQL's JSON number types: an integer stays an
  integer and a double keeps its `.0` (`d->'$.a'` of a stored 2.0 is 2.0,
  1e2 is 100.0) at the top level, inside extracted documents (`d->'$'`)
  and in string functions (`CONCAT(d->'$.a')`), and an extracted integer
  is embedded by JSON_ARRAY/JSON_ARRAYAGG/JSON_OBJECTAGG as written (it
  became 1.0). Through the embedded API an extracted JSON integer is now
  an int64 (was a float64). ORDER BY of a grouped JSON column follows
  MySQL's JSON order (numbers before strings), as ungrouped ORDER BY did.
- `SELECT *` of a view or of an earlier CTE inside a CTE or derived table
  keeps the columns' result types (`WITH x AS (SELECT * FROM v) SELECT v2
  FROM x` sends a DECIMAL view column as 3.00, not 3).
- A self-referential foreign key with ON UPDATE CASCADE or SET NULL acts
  as RESTRICT, as in MySQL/InnoDB: changing a key that rows of the same
  table (or the row itself) reference fails with 1451 instead of
  cascading the new value. Self-referential ON DELETE CASCADE is
  unchanged, FOREIGN_KEY_CHECKS=0 still skips the check, and a key whose
  columns reference themselves (`code REFERENCES t(code)`, which MySQL
  cannot create) keeps updating.
- `DEFAULT(col)` works in single-table SELECTs (select list, WHERE,
  HAVING, ORDER BY) as in MySQL: the column's literal default (NULL
  without one; DECIMAL defaults keep their scale), 1364 for a NOT NULL
  column without one, 3773 for an expression default, 1054 for an unknown
  column. It failed as an unknown function.
- Window ORDER BY sorts evaluate each row's sort key once and sort row
  indexes (stable by position) instead of re-evaluating the keys in every
  comparison and swapping entries reflectively: `ROW_NUMBER() OVER (ORDER
  BY v)` over 100k rows went from 460 ms to 190 ms. ORDER BY of plain and
  grouped results does the same (keys folded or mapped to ENUM positions
  once per row): `ORDER BY s` of a case-insensitive column over 100k rows
  went from 459 ms to 155 ms, `ORDER BY v` from 228 ms to 132 ms;
  `GROUP_CONCAT(x ORDER BY y)` over 100k rows from 600 ms to 160 ms, and
  set operations' ORDER BY likewise. Results are unchanged.
- Arithmetic over IF/CASE is DECIMAL-typed with the widest branch's
  scale, as in MySQL: `IF(vip, price, 0) * qty` is sent as 21.00 and
  0.00 and `IF(vip, price, 0) / 2` with six decimals (they were sent as
  doubles: 21, 0, 5.25).
- A NOT NULL ENUM column declared without DEFAULT defaults to its first
  member, as in MySQL: an INSERT leaving it out no longer fails with 1364
  in strict mode (nor warns in non-strict mode), `SET col = DEFAULT`
  gives the first member, and ALTER TABLE ADD COLUMN fills existing rows
  with it (they got ''). A NOT NULL SET without DEFAULT is still 1364.
  In non-strict mode an out-of-range YEAR is stored as 0000 (3000 was
  clamped to 2155).
- `CHAR(n, ... USING utf8mb4|utf8mb3|utf8)` returns NULL with warning 1300
  when its bytes are not valid UTF-8, as in MySQL (they were returned as
  is), and reads hex literals as numbers; `COALESCE()` with no argument is
  a syntax error (1064); 1690 messages write negative operands as MySQL
  prints them (`pow(-(2),2000)`).
- GROUP BY without ORDER BY returns groups in MySQL 8.4's order: sorted
  by key (NULL first) when MySQL groups by sorting (GROUP_CONCAT,
  JSON_ARRAYAGG, JSON_OBJECTAGG or a DISTINCT aggregate) or through an
  index on the grouped columns (no WHERE, or one on that index's columns),
  else in the order groups first appear (grouped joins: sorted for the
  sort-based aggregates); ENUM keys sort by declaration position and SET
  keys by bit mask. Past the parallel threshold
  (1,000 rows) groups were ordered by their encoded keys (1, 10, 2); they
  now keep first appearance there too. Windows inside expressions
  (`v - AVG(v) OVER (PARTITION BY g)`) order the rows like plain windows.
- A query with window functions and no ORDER BY returns its rows in the
  order of its last sorted window, as MySQL does (partitions by their
  keys, then the window's ORDER BY; ties keep the previous window's
  order): `SELECT id, ROW_NUMBER() OVER (ORDER BY score DESC) FROM t`
  lists the top score first instead of in table order. RANGE frames take
  fractional offsets (`RANGE BETWEEN 1.5 PRECEDING AND CURRENT ROW`); a
  fractional ROWS offset is MySQL's 3586. A set operation mixing an
  integer literal or integer function with a DECIMAL is DECIMAL
  (`SELECT 1 UNION ALL SELECT 2.5` sends 1.0 and 2.5), not DOUBLE.
- DECIMAL division follows MySQL's decimal library: the quotient keeps
  whole words of nine fraction digits, truncated, and later arithmetic
  reads it as is. `1/3` is still shown as `0.3333`, but `1/3*3 = 1` is now
  false, `FLOOR(1/3*3)` is 0 and `CAST(1/3 AS DECIMAL(20,10))` is
  0.3333333330, as in MySQL (a float quotient made them 1, 1 and
  0.3333333333). ROUND/TRUNCATE of a DECIMAL keep at most its scale
  (`TRUNCATE(2/3, 8)` is 0.6666, `TRUNCATE(1.255, 5)` 1.255 instead of
  1.25499), and CAST of a double to a DECIMAL with many digits, or the
  text of such a DECIMAL, goes through the shortest decimal text (no
  float noise such as 0.21428571399999998826). A division of an integer
  column, and FLOOR/CEIL of an exact number, are typed as MySQL types
  them (`CONCAT(qty/7)` is '0.2857', `FLOOR(d*100)/100` has scale 4).
  Through the embedded API a division now returns the digits MySQL keeps
  (`10/3` is 3.333333333, `10.0/3.0` the 18-digit Decimal
  3.333333333333333333) instead of the nearest float64. `TIMEDIFF` of a date-time
  and a date (or a time) is NULL and of two dates 00:00:00, and date-times
  written `2024-03-10T12:00` (no seconds) are read.
- Stored procedures: an EXIT handler now leaves the block that declared
  it when the condition is raised inside an IF, CASE or loop body of that
  block. The procedure used to go on with the statement after the IF, so
  a guarded transfer (`IF bal < amt THEN SIGNAL ...`, handler `ROLLBACK`)
  still ran its UPDATEs. Procedure names are compared case-insensitively
  (`CALL XFER()` finds `xfer`, and CREATE refuses a second name differing
  only in case), and a wrong argument count is MySQL's 1318 (`Incorrect
  number of arguments for PROCEDURE db.p; expected n, got m`; stored
  functions too) instead of 1105. A HAVING without grouping reports an
  unknown column in 'having clause', not 'field list'.
- Spatial: `ST_Crosses` and `ST_Overlaps` are implemented with MySQL 8.4's
  rules: NULL for dimension pairs they are not defined for (a polygon
  first, points against points for ST_Crosses, different dimensions for
  ST_Overlaps), a line's odd endpoints are its boundary, and holes are
  exterior. Spatial relations with an empty geometry now return NULL as in
  MySQL instead of 0, except `ST_Equals`/`MBREquals`, for which two empty
  geometries are equal. `ST_Touches` of a point on a boundary is 1 (a point
  on a polygon's edge was 0) and NULL for two point sets.
  `ST_Contains`/`ST_Within` no longer report a polygon as containing one
  that covers its hole.
- Spatial: the `ST_Collect` aggregate (also with DISTINCT, GROUP BY, joins
  and OVER) returns MySQL's collection of the non-NULL geometries in row
  order: a MULTIPOINT/MULTILINESTRING/MULTIPOLYGON when all are of one
  basic kind, else a GEOMETRYCOLLECTION, NULL without any. A non-geometry
  is 3037 and mixed SRIDs 4034 (as a NULL with a warning in a window).
- Spatial: `MBROverlaps`, `ST_LineInterpolatePoint`, `ST_LineInterpolatePoints`,
  `ST_PointAtDistance`, `ST_FrechetDistance` and `ST_HausdorffDistance` are
  implemented with MySQL 8.4's (Boost Geometry's) results on Cartesian SRSs:
  flat bounding boxes overlap only where their coordinate lies strictly
  inside the other box, repeated interpolated points carry Boost's rounding,
  a distance or fraction past the line is 1690, and argument type pairs
  MySQL has no algorithm for are 3704. Geographic SRSs are not supported
  for them.
- New spatial functions, with MySQL 8.4's results: ST_SwapXY, ST_Validate,
  ST_ConvexHull, ST_Simplify, ST_IsSimple, ST_Buffer of a point (with
  ST_Buffer_Strategy's point_circle and point_square; store locators build
  search areas this way) and ST_Buffer_Strategy. Buffers of lines and
  polygons and the geometric set operations (ST_Union, ST_Intersection,
  ...) are still missing.
- JSON wildcard paths follow MySQL: an element or member the rest of the
  path does not reach adds nothing (`$.a[*].b` over `[1, 2, {"b": "x"}]`
  was NULL), nested wildcards give one flat list of matches, a multi-path
  JSON_EXTRACT lists every match, and JSON_CONTAINS_PATH accepts wildcard
  paths (it failed with 3149). A JSON column of JSON_TABLE has MySQL's
  canonical text.
- `(a, b) IN ((1, 2), ...)` and OR-ed `a = ? AND b = ?` groups read
  their rows through a composite index on (a, b) (ORMs batch-load composite
  keys this way); they scanned the whole table (4.7 s for 500 pairs over
  20,000 rows, now ~120 ms whatever the table size).
- `(a, b) IN (SELECT x, y ...)` indexes the subquery's rows by the column
  with the most distinct values; keyed by the first column, each row was
  compared with every row sharing its first value (1 s at 20,000 rows, now
  60 ms).
- Joins on several columns (`l.shop = o.shop AND l.ord = o.no`) read the
  joined rows through a composite index's prefix per left row and hash on
  the most selective equality. They read every row matching the first
  column per left row and hashed on it, which grew quadratically (3 s at
  20,000 rows, now 16 ms; the order of the equalities no longer matters).
- `SET sql_require_primary_key = ON` is enforced as in MySQL (managed MySQL
  services turn it on): CREATE TABLE without a primary key (temporary
  tables and CREATE ... AS SELECT included) and ALTER TABLE ... DROP
  PRIMARY KEY fail with 3750. It was accepted and ignored.
- EXPLAIN FORMAT=JSON and FORMAT=TREE (and EXPLAIN ANALYZE, a tree) answer
  in MySQL's formats in MySQL sessions: one EXPLAIN column with MySQL's
  JSON layout (query_block, table / nested_loop, access type, keys, ref,
  rows, filtered, estimated cost_info) or iterator tree lines. They
  answered with the traditional table, which visual plan viewers could not
  read.
- SET sql_mode stores the modes as MySQL does: expanded (TRADITIONAL and
  ANSI set their modes), in MySQL's order, without empty items; an unknown
  mode (e.g. NO_AUTO_CREATE_USER, removed in MySQL 8.0) fails with 1231
  instead of being accepted.
- A session's other system variables keep what SET gave them (`SET SESSION
  wait_timeout = 600`, `unique_checks = 0` read back as their defaults),
  ON/OFF words work with @@ names (`SET @@autocommit = OFF` was an unknown
  column), SET GLOBAL no longer changes or clears the session's value, and
  SET max_allowed_packet for a session is MySQL's 1621.
- SHOW CREATE VIEW and information_schema.VIEWS report a view's own
  ALGORITHM and SQL SECURITY (they always said UNDEFINED / DEFINER, so a
  mysqldump of an SQL SECURITY INVOKER view recreated it as DEFINER in
  MySQL, running with its definer's privileges). SHOW EVENTS and VIEWS
  report the server's default collation instead of utf8mb4_bin.
- A FULLTEXT index on a partitioned table is refused with MySQL's 1214
  (CREATE TABLE with both, ADD FULLTEXT / CREATE FULLTEXT INDEX on a
  partitioned table, PARTITION BY of a table with one). It was accepted,
  and a mysqldump of such a schema could not be loaded into MySQL.
- SHOW CREATE USER answers from the server's accounts in MySQL's
  statement shape, without the password hash (it was a parse error);
  another account needs an administrator (1044), an unknown one is 1396.
  Errors 1044 and 1141 carry MySQL's SQLSTATE 42000 (they sent HY000).
- SELECT ... INTO OUTFILE 'file' [FIELDS ...] [LINES ...] and INTO DUMPFILE
  write the result to a server file inside the allowed directories
  (`-fdw-allowed-dir`, reported as @@secure_file_priv; none configured
  refuses it with MySQL's 1290), in MySQL's format byte for byte; an
  existing file is 1086. They were parse errors. Administrators only
  (MySQL's FILE privilege).
- CAST(x AS BINARY(N)) gives x's bytes cut or 0x00-padded to N bytes, and
  a binary cast compares byte-wise against a case-insensitive column (the
  value came back unchanged, a number as a number).
- A DOUBLE past BIGINT cast to SIGNED or UNSIGNED saturates at
  9223372036854775807 (or -9223372036854775808), as in MySQL; CAST(1e19 AS
  SIGNED) wrapped to -8446744073709551616.
- OPTIMIZE TABLE returns InnoDB's note row ("Table does not support
  optimize, doing recreate + analyze instead") before its status.
- A JSON null, array or object cast to a number is 0, as in MySQL (it was
  the JSON text: CAST(j->'$.a' AS SIGNED) of null gave 'null'); JSON values
  in arithmetic are DOUBLEs, so JSON_SET(..., j->'$.n' + 1) writes 4.0.
- STR_TO_DATE fills a month or day the format lacks with 0
  (STR_TO_DATE('2024-05', '%Y-%m') is 2024-05-00; it was 2024-05-01).
- An error in an UPDATE's SET expression reaches MySQL clients with the
  expression's own message (no "failed to evaluate SET expression" prefix).
- Integer + - * with an UNSIGNED operand (an UNSIGNED column, CAST AS
  UNSIGNED) is BIGINT UNSIGNED, as in MySQL: a negative result is error
  1690, so `UPDATE t SET stock = stock - 1` on an UNSIGNED column at 0 fails
  instead of storing -1. DIV and % of values past BIGINT are exact
  (18446744073709551615 DIV 2 failed as out of range, % 10 gave 6).
- ST_Area of anything but a POLYGON/MULTIPOLYGON fails with MySQL's 3516
  (it returned 0), and ST_Length of a point or polygon is NULL (it failed
  with 3037).
- ALTER TABLE ... REORGANIZE PARTITION refuses RANGE bounds that do not
  increase strictly (1493); they were accepted and left overlapping
  partitions. A value no RANGE/LIST COLUMNS partition takes reports MySQL's
  "Table has no partition for value from column_list".
- An unknown column in GROUP BY or HAVING of a single-table SELECT is
  MySQL's 1054 naming the clause ('group statement', 'having clause'),
  also when the table is empty (it was not reported then).
- `LIMIT -1` and `OFFSET -1` are syntax errors (1064), as in MySQL; they
  failed at run time with error 1105.
- ON DUPLICATE KEY UPDATE finds a conflict on a UNIQUE key over a
  generated column (it failed with 1062); `VALUES(c)` of a column the INSERT
  leaves out is the column's default; a row alias reference to such a
  column (`new.c`) fails with 1054 before any row is written (the rows
  without a conflict were inserted first).
- INSERT IGNORE numbers AUTO_INCREMENT rows as MySQL does: a skipped row's
  value goes to the statement's next row (it left a gap), and the statement
  still uses up one value per row, so later inserts continue after them.
- Keywords MySQL does not reserve name columns in expressions: `SELECT id,
  full FROM t` was a parse error.
- Regular expressions use ICU's Unicode classes, as MySQL does:
  `[[:alpha:]]`, `[[:alnum:]]`, `\w` match accented and non-Latin letters,
  `[[:digit:]]`/`\d` any decimal digit, `[[:punct:]]` punctuation only
  ('$' and '+' are symbols, no longer matched).
- A DECIMAL column read through a derived table, view or CTE keeps its
  scale in JSON (`JSON_OBJECT('a', x.amount)` gives 10.00, not 10).
- DOUBLE arithmetic with an exact DECIMAL (more than 15 digits) is a
  DOUBLE, as in MySQL; it was computed exactly and printed every digit.
- An IN list item that is JSON (`0 IN (j->'$.k')`) compares as JSON, as
  in MySQL: a JSON string no longer equals the number at its start.
- FIND_IN_SET of a constant in a SET column returns the member's position
  in the column's definition (`FIND_IN_SET('c', tags)` of SET('a','b','c')
  holding 'a,c' is 3), as MySQL does; it was the place in the value's text.
- Non-strict writes of impossible dates warn as MySQL does: 1264 "Out of
  range" for a date that does not exist ('2024-02-30'), 1265 "Data
  truncated" for a field past its range ('2024-13-01', hour 25).
- ORDER BY of a JSON column sorts in MySQL's JSON order (null, numbers,
  strings, objects, arrays, booleans; objects and arrays by their size), in
  base tables and window ORDER BY too; it sorted by the stored text. Two
  different JSON objects compare by size, then member by member (`j <
  CAST('{"b":1}' AS JSON)` was false for every object). Window MIN/MAX/LAG
  ... of a JSON extraction are typed JSON, so strings reach clients quoted.
- ADDTIME/SUBTIME keep the fractional digits of the wider argument
  (`ADDTIME(datetime3_col, '01:00:00')` prints `.000`), and COALESCE/IFNULL/
  IF/CASE of a DATE, a DATETIME and a string are strings: their DATE values
  print as dates, not with a midnight time.
- `LOCK INSTANCE FOR BACKUP` and `UNLOCK INSTANCE` are accepted (they
  were parse errors for backup tools), and information_schema.COLLATIONS /
  SHOW COLLATION list utf8mb4_turkish_ci and utf8mb4_tr_0900_ai_ci.
- GROUP_CONCAT results in a session (MySQL protocol connections) are cut
  at group_concat_max_len bytes, 1024 by default, with warning 1260, as
  MySQL does; `SET group_concat_max_len = n` raises it (it was ignored and
  results were never cut). Embedded calls without a session are not cut.
- `max_execution_time` and the `/*+ MAX_EXECUTION_TIME(n) */` hint limit
  a SELECT's time (error 3024); they were ignored.
- `SET NAMES cs COLLATE c` and `SET collation_connection` set the
  collation literal-only comparisons use (`'a' = 'A'` is false under
  utf8mb4_bin); the server default was always used.
- `SELECT id, @@sql_mode FROM t` (a system variable in a SELECT with FROM)
  works; it failed with "column not found".
- `SET sql_mode = DEFAULT` and `SET SESSION sql_mode = @@GLOBAL.sql_mode`
  restore the server's strict sql_mode; both left the session non-strict
  (DEFAULT evaluated to NULL and @@GLOBAL read the session's value), so
  out-of-range and truncated values were stored silently. `@@GLOBAL.x`
  reads the server's value. `SET time_zone = DEFAULT` is accepted.
- JSON_PRETTY writes MySQL's text: keys in MySQL's order (was
  alphabetical), DECIMAL values with their scale (146.50 was 146.5),
  `<`, `>` and `&` unescaped (were \u003c ...); invalid JSON is error
  3141. A DECIMAL inside JSON_ARRAYAGG/JSON_OBJECTAGG keeps its scale
  when the aggregate is used inside another JSON function.
- BETWEEN compares all three operands as numbers when one is numeric, as
  MySQL does: `'5' BETWEEN 1 AND '10'` is true (it compared '5' with '10'
  as text), also when a numeric column is NULL in the row.
- GREATEST and LEAST with a DATE/DATETIME/TIMESTAMP argument compare and
  return dates: `LEAST(d, '2024-2-1')` picked the wrong value by string
  comparison and `GREATEST(d, 20240201)` returned the number.
- BIGINT values past 2^53 keep every digit through CAST AS
  SIGNED/UNSIGNED (also of JSON values such as `j->'$.id'`), division,
  AVG, BIT_OR/BIT_AND/BIT_XOR, TRUNCATE and FORMAT; they went through a
  float64 (CAST(9007199254740993 AS SIGNED) was 9007199254740992 and
  CAST(9223372036854775807 AS SIGNED) overflowed to the minimum).
  Out-of-range DECIMALs and integer strings are clamped as MySQL clamps
  them.
- CREATE VIEW expands `*` when the view is created, as MySQL does: a
  column added to the table later no longer appears in the view, and a
  view whose columns were dropped fails with error 1356 instead of
  returning other columns. CHECK TABLE of a view checks its definition.
- `SELECT g FROM t GROUP BY g WITH ROLLUP` (no aggregate in the select
  list, e.g. with ANY_VALUE) returns one grand total row; it returned one
  per table row.
- Multi-valued indexes (`INDEX ((CAST(j->'$.tags' AS UNSIGNED ARRAY)))`)
  and FULLTEXT keys `WITH PARSER ngram` are accepted; they were parse
  errors, so CREATE TABLE of such schemas failed. MATCH over an ngram key
  searches two-character tokens, as MySQL does for Chinese, Japanese and
  Korean text. FULLTEXT keys keep their COMMENT.
- INVISIBLE indexes are recorded and reported as invisible (SHOW CREATE
  TABLE, information_schema.STATISTICS.IS_VISIBLE, SHOW INDEX), and ALTER
  INDEX ... VISIBLE|INVISIBLE changes it; they were reported visible, so
  dumps lost the attribute.
- A column of JSON extractions in a derived table, CTE or view (`SELECT
  j->'$.k' x ...`) compares and sorts as JSON in the outer query, as in
  MySQL: `WHERE x = 'v'` matched rows whose value was the number 0, `x =
  1` matched `true`, and `ORDER BY x` sorted strings last.
- DECIMAL divisions embedded in JSON (JSON_OBJECT, JSON_ARRAY,
  JSON_ARRAYAGG, JSON_OBJECTAGG) carry MySQL's digits: `JSON_ARRAY(1/3)`
  is `[0.333333333]` (was `[0.3333333333333333]`), `SUM(p)/COUNT(*)` of a
  DECIMAL(10,2) is `2.750000000`, and a DECIMAL times an integer column
  keeps the DECIMAL's scale (`6.00`, was `6`), also in CONCAT and CAST AS
  CHAR. `CAST(x AS DECIMAL(p,s))` has scale s there too.
- utf8mb4_general_ci, utf8mb4_unicode_ci, utf8mb4_unicode_520_ci and
  utf8mb4_turkish_ci ignore trailing spaces in comparisons, grouping,
  DISTINCT and UNIQUE ('a' = 'a '), as MySQL's PAD SPACE collations do;
  LIKE and the 0900 collations still count them. A UNIQUE index of such a
  column that holds values differing only in trailing spaces keeps
  byte-wise keys when it is rebuilt on open.
- Case-insensitive collations compare by their own rules, as MySQL 8.4
  does: utf8mb4_0900_ai_ci, utf8mb4_unicode_ci and utf8mb4_unicode_520_ci
  keep 'ı' a letter after 'i' ('ılık' <> 'ilik') and read 'ß' as 'ss';
  utf8mb4_turkish_ci and utf8mb4_tr_0900_ai_ci treat ç, ğ, ı, ö, ş, ü as
  letters of their own and 'I' as the capital of 'ı' ('Işık' = 'ışık',
  'çiçek' <> 'cicek'); utf8mb4_general_ci reads 'ß' as 's' and keeps 'ø',
  'đ', 'ł', 'ħ' apart; 0900_ai_ci reads 'ø' as 'o' and 'æ' as 'ae'. Every
  _ci collation used to fold like general_ci. Folded indexes are rebuilt
  once when a database is opened. MAX of an indexed case-insensitive
  column returns the last of equal values, as MySQL does.
- ORDER BY of a grouped join over a case-insensitive column sorts by the
  column's collation (`GROUP BY a.name ORDER BY a.name` put 'Zoë' before
  'Çiğdem'); the single-table grouped path already did.
- JSON_SET, JSON_INSERT, JSON_REPLACE, JSON_REMOVE and JSON_ARRAY_APPEND/
  INSERT keep whole DOUBLEs of the document as doubles (`1.0`, `5000.0`):
  they were written back as integers, so a JSON column updated with
  JSON_SET changed `{"f": 1.0}` to `{"f": 1}`.
- `->>` and `JSON_UNQUOTE(JSON_EXTRACT())` of a number return its JSON text:
  a DECIMAL embedded by JSON_OBJECT/JSON_OBJECTAGG keeps its scale
  (5000.00, was 5000) and an exponent number prints as MySQL prints a
  DOUBLE (1e2 is 100.0). Known difference: a fractional number parsed from
  JSON text is a DOUBLE in MySQL (`'{"a":5000.00}'` reads 5000.0) but keeps
  its written text here.
- information_schema.ROUTINES (and SHOW PROCEDURE/FUNCTION STATUS) report a
  routine's COMMENT and SQL SECURITY INVOKER; the comment was always empty
  and every routine reported DEFINER.
- A DOUBLE written to an integer column, or cast AS SIGNED/UNSIGNED, rounds
  half to even as MySQL does (2.5e0 is 2, 3.5e0 is 4); DECIMAL and string
  halves still round away from zero (2.5 is 3). DOUBLE values are exponent
  literals, FLOAT/DOUBLE columns (INSERT ... SELECT too), DOUBLE functions
  and float64 parameters (the binary protocol's DOUBLE). `CAST(x AS
  INTEGER)` keeps truncating.
- `EXECUTE stmt USING @v` with a user variable set from a DECIMAL value
  works again (it failed with "cannot add non-numeric values" since user
  variables kept their DECIMAL scale).
- JSON built from JSON aggregates nests documents as MySQL does:
  `JSON_OBJECT('k', JSON_ARRAYAGG(x))` is `{"k": [1, 2]}` (it was
  `{"k": "[1, 2]"}`), also for a derived table's JSON column
  (`JSON_ARRAYAGG(doc)` over `SELECT JSON_OBJECT(...) doc`), a scalar
  subquery returning JSON and windowed JSON aggregates.
  `JSON_ARRAYAGG`/`JSON_OBJECTAGG ... OVER (...)` are computed (they were
  NULL). HAVING with an aggregate inside a function (`HAVING ABS(SUM(x)) >
  3`) works; it failed with "FUNCTION sum does not exist".
- JSON_STORAGE_SIZE returns the size of MySQL's binary JSON format.
- JSON_SCHEMA_VALID and JSON_SCHEMA_VALIDATION_REPORT are implemented (JSON
  Schema draft 4, as MySQL 8.4 implements it, with MySQL's report
  locations), so tables with `CHECK (JSON_SCHEMA_VALID(...))` can be
  created. Invalid JSON text in a function argument is error 3141.
- JSON_SET, JSON_INSERT, JSON_REPLACE, JSON_ARRAY_APPEND and
  JSON_ARRAY_INSERT store a string value as a JSON string, as MySQL does:
  `JSON_SET(doc, '$.a', '1')` stored the number 1 and `'[1]'` an array
  (only JSON-typed values are documents). JSON_SET follows MySQL's path
  rules: an index on a scalar or object reads it as a one-element array,
  an index past an array's end appends, a missing parent changes nothing
  and `$` replaces the document (it failed with "not an array at segment").
  DECIMAL values keep their scale (1.50) and large doubles their exponent
  form. JSON_ARRAY_INSERT with a path not ending in an index is 3165.
- `ALTER TABLE ... MODIFY` of a generated column may change its expression
  and type (every row is computed again), as in MySQL; it was refused.
  Changing VIRTUAL/STORED, or turning a column into a generated one or
  back, is MySQL's 3106.
- EXPLAIN over the MySQL protocol answers in MySQL's traditional format
  (id, select_type, table, partitions, type, possible_keys, key, key_len,
  ref, rows, filtered, Extra; one row per table read, from the engine's
  real access path), which MySQL tools parse; it sent the engine's plan
  tree. The embedded API keeps the plan tree. `DESCRIBE t col` /
  `DESCRIBE t 'pattern'`, `DESCRIBE SELECT ...` and `EXPLAIN t` work as in
  MySQL (`EXPLAIN WAT` now parses as DESCRIBE of a table WAT).
- A DATETIME(fsp)/TIMESTAMP column compared with a date-time string of
  another fractional length matches as in MySQL: `dt = '2024-05-06
  07:08:09'` finds a DATETIME(3) row stored as `...09.000`, and
  `'...09.12300'` equals `...09.123` (they were compared as text).
- An ENUM column IN a list holding numbers and strings compares each
  number with the ENUM's position and each string with its text, also
  for placeholders bound to numbers (`cat IN (?, ?)` with 'a' and 2).
- Stored procedure and function parameters have their declared types, as
  in MySQL: arguments are converted (`CALL p(2.4)` of an INT parameter
  passes 2, a DATE parameter drops the time, a VARCHAR(2) one refuses
  'abc' with 1406), OUT parameters start NULL instead of the caller's
  variable's value, and SET keeps the type. A DECIMAL(p,s) OUT parameter
  and `SET @v = <decimal>` keep the scale in the user variable (`SELECT
  @v` prints 7.00, was 7). Conversion errors in stored programs name the
  variable instead of 'variable'.
- `CREATE TABLE ... AS SELECT` types expression columns as MySQL 8.4:
  integer and string literals (`int`/`bigint`, `varchar(n)`), ABS/ROUND/
  TRUNCATE/CEIL/FLOOR, `DIV`, `%`/MOD, COALESCE/IFNULL/IF/NULLIF/CASE/
  GREATEST/LEAST of integers or DOUBLEs, and the DECIMAL precision of
  ROUND/TRUNCATE, division, `%` and COALESCE-like functions (they were
  TEXT over an empty table and `decimal(65,s)`). Expressions that cannot
  be NULL (literals, `a + 1` of NOT NULL columns, COALESCE with a NOT NULL
  argument, ...) are `NOT NULL DEFAULT 0` / `''` columns, and the MySQL
  protocol flags such result columns NOT_NULL, as MySQL does.
- `CREATE TABLE ... LIKE` copies the table COMMENT and ROW_FORMAT, which
  were lost (`cloneTableDef` left them out, so every `Catalog.GetTable`
  copy had no comment).
- ENUM and SET columns passed to functions that take numbers are read as
  their position / bit mask, as in MySQL: `ABS(e)`, `ROUND(e)`, `MOD(e, 2)`,
  `LEFT(s, e)`, `ELT(e, ...)`, `FORMAT(e, 1)`, `INTERVAL e DAY` and
  `e BETWEEN 2 AND 3`. They used the member's text (0, '' or NULL, and
  MOD failed).
- `CAST(x AS YEAR)` follows MySQL 8.4: numbers are rounded and two-digit
  years mapped (24 is 2024, 70 is 1970), strings read by their leading
  integer ('0' is 2000), DATE/DATETIME values give their year, and values
  outside 1901..2155 are NULL with warning 1292 (1525 for text that is no
  number). The value used to be returned unchanged.
- `mysql.user` reports MySQL's privilege columns (`Select_priv`, ...,
  `Super_priv`, `Create_user_priv`) from the server's grants, and
  `mysql.db`, `mysql.tables_priv` (and the empty `mysql.columns_priv` and
  `mysql.procs_priv`) are served too, as phpMyAdmin's user pages read them.
- information_schema serves `USER_PRIVILEGES`, `SCHEMA_PRIVILEGES`,
  `TABLE_PRIVILEGES` and `COLUMN_PRIVILEGES` (they were unknown tables,
  which phpMyAdmin, DBeaver and Navicat query) from the server's accounts:
  an administrator holds MySQL's static privileges on `*.*` with GRANT
  OPTION, other accounts USAGE plus their grants. A user without CREATE
  USER sees only its own rows, as in MySQL.
- Spatial columns follow MySQL's rules: a value that is not a geometry of
  the column's kind fails with 1416, and a column's `SRID n` attribute
  (now kept; it was dropped) refuses geometries of another SRID (3643).
  SHOW CREATE TABLE writes the attribute (`/*!80003 SRID 4326 */`) and
  SPATIAL KEYs, which are kept as ordinary indexes and listed by SHOW INDEX
  and information_schema.STATISTICS as SPATIAL (Sub_part 32); a SPATIAL
  index needs one NOT NULL geometry column (1252, 1687). New
  information_schema.ST_GEOMETRY_COLUMNS and COLUMNS.SRS_ID.
- Spatial functions (they were unknown): `POINT`/`LINESTRING`/`POLYGON`/
  `MULTI*`/`GEOMETRYCOLLECTION` constructors, `ST_GeomFromText`/`WKB`/
  `GeoJSON` and their typed variants, `ST_AsText`/`ST_AsBinary`/
  `ST_AsGeoJSON`, `ST_SRID`, `ST_X`/`ST_Y`/`ST_Latitude`/`ST_Longitude`
  (getters and setters), `ST_Distance` (geodesic for SRID 4326 points),
  `ST_Distance_Sphere`, `ST_Length`, `ST_Area`, `ST_Contains`/`Within`/
  `Intersects`/`Disjoint`/`Equals`/`Touches`, the `MBR*` relations,
  `ST_Envelope`, `ST_MakeEnvelope`, `ST_Centroid`, accessors
  (`ST_GeometryType`, `ST_NumPoints`, `ST_PointN`, ...) and the geohash
  functions. Values use MySQL's internal format (SRID + WKB), so POINT and
  GEOMETRY columns written by these functions read back as in MySQL.
  Geographic distances other than between points and geographic areas are
  refused (1235).
- Arithmetic with a string operand is DOUBLE, as in MySQL:
  `9223372036854775807 + 'abc'` is 9.223372036854776e18 (it stayed BIGINT)
  and JSON embeds `'1' + 1` as `2.0`.
- JSON functions write a whole DOUBLE with `.0` as MySQL does
  (`JSON_OBJECT('a', double_col)` of 2 is `{"a": 2.0}`, was `{"a": 2}`):
  DOUBLE columns, exponent literals, DOUBLE functions, and ABS/CEIL/FLOOR/
  ROUND/TRUNCATE/SUM/AVG/MIN/MAX of DOUBLE arguments. The same expressions
  count as DOUBLE for ROUND's half-to-even rule and DOUBLE arithmetic.
- A set operation column with a DECIMAL branch and an integer literal
  branch is DECIMAL (`1.50 UNION 9223372036854775807` gives
  `9223372036854775807.00`), also in derived tables and CTEs, where the
  integer could turn into a float.
- In strict mode, text an integer column cannot read because a number is
  followed by other text (`'12abc'`), and any text a FLOAT/DOUBLE column
  cannot read, fail with 1265 "Data truncated for column", as in MySQL
  (they were 1366); text without a number in an integer column and bad
  DECIMAL text stay 1366.
- A string written to an ENUM column that names no member but is a whole
  number is the value at that position, as in MySQL: `'2'` stores the
  second value (drivers such as PDO send numbers as text). It failed with
  1265.
- A subquery reading an outer JSON column keeps it JSON:
  `EXISTS (SELECT 1 FROM t2 WHERE t1.j)` is true for an object and
  `t1.j = 'x'` matches the JSON string "x" (the outer value was
  substituted as plain text).
- Unary minus of a DATE/DATETIME/TIME column negates its number
  (`-d` is -20240131100000, was -2024).
- A JSON column compared with a non-JSON value (`=`, `<`, `IN`, ...) is a
  JSON comparison, as in MySQL: `j = 'x'` matches the JSON string `"x"`
  (it compared the stored text `"x"` and missed), `j < 1` is false for
  objects and arrays (they sort after numbers), and `j IN (1, 'x')` matches
  both. XOR reads a JSON column's truth like WHERE (`j XOR 0` of an object
  is 1, was 0).
- `ALTER TABLE ... ALTER COLUMN c DROP DEFAULT` on a nullable column leaves
  it without any default, as in MySQL: an INSERT that omits it fails with
  1364 in strict mode (non-strict: NULL with a 1364 warning), and SHOW
  CREATE TABLE no longer prints `DEFAULT NULL` for it. It used to store
  NULL silently. `SET DEFAULT` or MODIFY/CHANGE give it a default again.
- Arithmetic and SUM/AVG over ENUM and SET columns are typed DOUBLE in
  result metadata, as MySQL types them (was BIGINT).
- `EXTRACT` supports the MICROSECOND composite units (`DAY_MICROSECOND`,
  `HOUR_MICROSECOND`, `MINUTE_MICROSECOND`, `SECOND_MICROSECOND`; they
  were an unknown function), and time units of a negative TIME are
  negative (`EXTRACT(HOUR FROM TIME '-12:30:00')` is -12, was 12);
  `EXTRACT(DAY_SECOND FROM <TIME>)` counts full hours (was NULL).
- `CHARSET(col)` of a VARCHAR/TEXT column is `utf8mb4` (it was `binary`
  for stored values) and of a VARBINARY/BLOB column `binary`.
- `ORDER BY` of a SET column sorts by its bit mask, as MySQL does
  (`'' < 'b' < 'c' < 'a,c'` for `SET('a','b','c')`); it sorted the text.
- `CAST(str AS SIGNED|UNSIGNED)` reads the integer the string starts with
  and warns (1292) about the rest: `CAST('1e3' AS SIGNED)` is 1 (was 1000),
  and `CAST('1.5' AS SIGNED)` now warns.
- `EXP` and `POW` results past the DOUBLE range fail with 1690 ("DOUBLE
  value is out of range in 'exp(710)'"); they returned NULL.
- `+ - *` with an approximate operand (an exponent literal, a FLOAT/DOUBLE
  column, a DOUBLE function) is DOUBLE arithmetic: `0.1e0 + 0.2e0` is
  0.30000000000000004 and not equal to 0.3 (it was rounded to the operands'
  decimals like DECIMAL arithmetic).
- `JSON_VALUE` accepts MySQL 8's `RETURNING type`, `{NULL | ERROR |
  DEFAULT v} ON EMPTY` and `... ON ERROR` clauses (they were a syntax
  error): a value that does not convert to the type is NULL by default, a
  missing path NULL, `ERROR ON ERROR` fails with 1690 and `ERROR ON EMPTY`
  with 3966. Without RETURNING, an object or array is MySQL's text
  (`{"b": 1}`, was `{"b":1}`) and a JSON true is `true` (was 1).
- JSON functions that read a document (JSON_TYPE, JSON_CONTAINS,
  JSON_LENGTH, JSON_EXTRACT, JSON_SET, ...) keep an extracted JSON string
  a string: `JSON_TYPE(j->'$.a')` of `"2"` is STRING (was INTEGER), and of
  `"x"` no longer fails as invalid JSON.
- A NULL or missing value for a primary key that is not an integer is
  refused as in MySQL (1048 for NULL, 1364 for a column left out) and,
  with IGNORE or outside strict mode, stored as the type's implicit
  default `''` with a warning. Such rows were stored with a generated
  row number as their key value (`'1'`, `'2'`, ...), in strict mode too.
  An omitted INTEGER primary key still gets a generated value. Rows that
  earlier versions stored this way cannot be found by their key (`WHERE
  k = '1'`): CHECK TABLE now reports them and REPAIR TABLE (or REINDEX)
  moves them under their value's key.
- CAST/CONVERT to DECIMAL(M,D) refuses what MySQL refuses: a scale past
  30 (1425), a precision past 65 (1426) and a scale past the precision
  (1427); `CAST(1/3 AS DECIMAL(40,35))` returned 0.
- FORMAT of text counts its leading number (`FORMAT('abc', 2)` is
  `0.00`, was NULL); LOWER/UPPER leave binary strings unchanged
  (`LOWER(0x41)` is `A`, `UPPER(BINARY 'abc')` is `abc`), as in MySQL;
  COERCIBILITY() is implemented.
- SHOW GRANTS [FOR user] on an authenticating MySQL server answers from
  the account's privileges (every user was shown root's ALL PRIVILEGES);
  another account's grants need an administrator (1044), an unknown
  account is 1141. SHOW CHARACTER SET and SHOW COLLATION report the
  server's default collation as utf8mb4's default (it was always
  utf8mb4_bin).
- COUNT is declared BIGINT also over no rows, and SUM/AVG of a DOUBLE
  column, the statistical aggregates and arithmetic with a DOUBLE operand
  or a float argument are declared DOUBLE, as MySQL types them (over no
  rows or NULLs they were VARCHAR).
- A binary string written to a BIT column is read as its bytes,
  big-endian, as in MySQL (Connector/J and prepared statements send BIT
  values as bytes; `0xff` was refused as an incorrect integer value).
- ALTER TABLE ... MODIFY over rows that do not fit fails as MySQL 8.4
  does: NULLs into NOT NULL are 1138 when the type stays and 1265 "Data
  truncated" when the values are converted to another type, and a value
  a shorter type of its own kind cuts is 1265 (was 1406). The 1075
  message starts with a capital letter, as MySQL's.
- Non-strict writes record MySQL's warnings: `'12abc'` into an integer
  column and text into a FLOAT/DOUBLE are 1265 (were 1366), an
  impossible date is 1264 and text that is no date 1265 (both were 1292),
  and a NOT NULL column without a default left out of an INSERT is 1364
  (no warning was recorded).
- A JSON value as the condition of IF or CASE WHEN is read as a number,
  as in MySQL (`true` is 1; `false`, `null`, strings without a leading
  number, arrays and objects are 0); `j IS TRUE` of a JSON column counts
  every value but the number 0 as true, like WHERE (it was false for
  JSON `false`, `null`, strings and arrays).
- `--` starts a comment only when followed by whitespace, a control
  character or the end of the input, as in MySQL: `SELECT 5--2` is 7 and
  `SELECT --1` is 1 (both were cut off as comments, and a multi-statement
  query split after such a `--` lost its following statements).
- In number contexts a DATETIME(n)/TIME(n) value keeps its n fractional
  digits (`dt + 0` is `20240301000000.00`) and AVG of a YEAR column is a
  DECIMAL of scale 4 (`2021.0000`), as in MySQL.
- INSTR, LOCATE and POSITION over case-insensitive strings follow
  MySQL's rule: the substring is compared with the stretch of the string
  of the same length in bytes, so case folds but an accented letter that
  is longer in UTF-8 does not match its plain form (`LOCATE('e',
  'Émile')` is 5, `LOCATE('ğ', 'cagri')` 0; both matched before).
- CREATE VIEW refuses a body with an ambiguous column (1052) also when it
  joins a view (such views were stored and failed at every SELECT), the
  1052 message names the clause (`in where clause`, `in order clause`,
  ...), and SHOW CREATE VIEW of a missing view is 1146. SQL-level
  PREPARE of a statement naming a missing table fails with 1146 (it
  failed only at EXECUTE), and EXECUTE with the wrong number of USING
  variables is 1210.
- Integer arithmetic (`a + 1`, `t * 2`, `-i`) is typed as MySQL types it:
  CREATE TABLE ... AS SELECT and view columns are `int` or `bigint` by
  MySQL's display lengths (view columns were `text`), and DECIMAL
  arithmetic with an integer column counts the column's digits (`i + d`
  is DECIMAL(13,2), it was DECIMAL(65,2)). information_schema reports a
  SET column's length as its members joined by commas, a functional key
  part's EXPRESSION in MySQL's canonical form with NULLABLE derived from
  the expression, and keys over virtual columns after the others.
- Predicates (`a = b`, `IN`, `LIKE`, `IS NULL`, `NOT`, `AND`, ...) and
  MySQL's integer functions (`LENGTH`, `LOCATE`, `MONTH`, `JSON_LENGTH`,
  `CRC32`, ...) are typed as MySQL types them: `CREATE TABLE ... AS
  SELECT` makes them `int`/`bigint` columns (predicates were `text`), and
  their result columns are declared BIGINT even when every value is NULL
  (they were VARCHAR).
- A row may reference itself through a foreign key on INSERT
  (`INSERT INTO node (id, parent) VALUES (5, 5)`), as in InnoDB; it
  failed with 1452. Foreign key error messages (1451/1452) name a
  declared `ON UPDATE/DELETE RESTRICT` as SHOW CREATE TABLE does, and
  `information_schema.REFERENTIAL_CONSTRAINTS.UNIQUE_CONSTRAINT_NAME`
  names the referenced key (it was always `PRIMARY`).
- CHECK constraints declared or altered `NOT ENFORCED` are kept instead
  of dropped: they are not checked, SHOW CREATE TABLE marks them
  `/*!80016 NOT ENFORCED */`, information_schema reports `ENFORCED = NO`,
  and `ALTER CHECK name ENFORCED` checks the existing rows first (3819).
  `DROP CHECK` and `ALTER CHECK` now find column-level checks (they
  failed with 3821). Unnamed checks are named `t_chk_N` in the order they
  are written, column and table checks alike, and the names are fixed at
  CREATE TABLE; RENAME TABLE renames `old_chk_N` names and CREATE TABLE
  LIKE renumbers them for the copy, as MySQL does. A negative value for an
  UNSIGNED column that has its own CHECK fails with 1264, not 3819.
- SHOW CREATE FUNCTION / PROCEDURE report the routines' sql_mode
  (STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION, as
  information_schema.ROUTINES does); it was empty, so `mysqldump --routines`
  restored routines into MySQL in non-strict mode.
- Trigger and stored function bodies support `DECLARE CONTINUE | EXIT
  HANDLER` (triggers failed every row with "unsupported trigger statement
  type", functions with "not supported in a stored function"), RESIGNAL
  and warning-class SIGNAL, with the same handler rules as stored
  procedures; SELECT ... INTO of no rows raises NOT FOUND for handlers.
- Fixed: a stored program handler whose BEGIN ... END body raised an
  error handled that error itself, again and again, so the CALL never
  returned. As in MySQL, a handler's own block's handlers are inactive
  while it runs and what it raises propagates to the enclosing blocks.
  RESIGNAL (plain, with SET items or a new SQLSTATE) is supported, SIGNAL
  works outside stored programs, and SIGNAL of a class '01' SQLSTATE
  records a warning instead of failing.
- `GET [CURRENT | STACKED] DIAGNOSTICS` is supported (it was a parse
  error): statement items NUMBER and ROW_COUNT and condition items
  MESSAGE_TEXT, MYSQL_ERRNO, RETURNED_SQLSTATE, CLASS_ORIGIN, ... into user
  or stored program variables, inside handlers (the activating condition)
  and in sessions (the last statement's warnings), as in MySQL.
- UPDATE IGNORE and DELETE IGNORE record a warning (1062, 3819, 1451/1452)
  for each row they skip, as MySQL does; they were silent. ROW_COUNT() is -1
  after every statement that returns rows (SHOW included; it kept the
  previous count) and 0 after SET and DDL (it was -1).
- DROP DATABASE drops the database's events too, as MySQL does; they were
  kept and kept running. SHOW ENGINE INNODB STATUS|MUTEX, SHOW PROFILES,
  SHOW PROFILE and information_schema.INNODB_TRX answer with MySQL's result
  shapes (no data) for monitoring tools; they failed.
- A string, boolean or column-text INTERVAL amount is read by its leading
  integer, as in MySQL (`INTERVAL '3x' DAY` is 3 days, `'abc'` 0 days,
  `d + INTERVAL varchar_col DAY` works); it failed with "INTERVAL value must
  be numeric". A DATETIME(3) value plus a fractional SECOND interval keeps
  three fractional digits.
- Fixed: an INSERT whose primary key value is non-deterministic
  (`FLOOR(RAND() * 1000000)`) stored the row under a different key than
  the value it holds (the expression was evaluated twice), so lookups by
  its id missed it and CHECK TABLE reported the table corrupt. Tables
  written that way can be repaired with REPAIR TABLE.
- `CAST(x AS DECIMAL(p,s))` clamps a value past the type's range to its
  largest value, as MySQL does: `CAST(99999 AS DECIMAL(4,1))` is 999.9 (it
  was 99999.0) and plain DECIMAL is DECIMAL(10,0).
- Fractional INTERVAL amounts follow MySQL: `INTERVAL 1.5 DAY` (and HOUR,
  MONTH, ...) rounds to 2 (it was truncated to 1), `INTERVAL 1.5 SECOND` and
  `TIMESTAMPADD(SECOND, 1.5, d)` add 1.5 seconds, a date-time result shows
  `.ffffff` only when it has microseconds (`'2024-01-01' + INTERVAL 1000000
  MICROSECOND` is `2024-01-01 00:00:01`), and FROM_UNIXTIME keeps the
  argument's fraction (`FROM_UNIXTIME(1718445600.5)` ends in `.5`).
- Result metadata follows MySQL for integers and predicates: comparisons,
  LIKE, IN and EXISTS results are LONGLONG (they were TINYINT(1), which
  Connector/J returns as Boolean where MySQL gives Long), BOOLEAN and
  TINYINT(1) columns are TINY of length 1 (it was 4, so they were not read
  as Booleans), and unsigned TINYINT/SMALLINT/INT lengths are one shorter.
- An INSERT into a table without a primary key or AUTO_INCREMENT column
  reports insert id 0 and leaves LAST_INSERT_ID() unchanged, as MySQL
  does; the hidden row number keying its rows was reported, so writing a
  log row after an AUTO_INCREMENT insert changed LAST_INSERT_ID().
- String function results (CONCAT, CONCAT_WS, UPPER/LOWER, TRIM, LEFT/RIGHT,
  LPAD/RPAD, SUBSTRING, REPLACE, IFNULL/COALESCE of strings) are typed
  VARCHAR(n) with MySQL's maximum length (`CONCAT(v, c)` of VARCHAR(10)
  and CHAR(3) is VARCHAR(13), `CONCAT('ab', int_col)` VARCHAR(13)):
  CREATE TABLE ... AS SELECT creates varchar columns (they were text), views
  report the type and clients get the column length.
- JSON paths accept MySQL 8's `$[last]`, `$[last-N]` and `$[M to N]`
  (they failed with "invalid array index"), `$[0]` of a scalar is the
  scalar, and a path must start with `$` (`'a'` was read as `$.a`; MySQL
  3143). JSON_REMOVE follows MySQL: a path that does not exist leaves the
  document unchanged (it failed with "key not found"), every path is
  applied in turn, a NULL argument gives NULL, and `$`, wildcards and
  ranges fail with 3153/3149.
- JSON_OBJECT, JSON_ARRAY, JSON_ARRAYAGG and JSON_OBJECTAGG embed
  DATETIME, TIMESTAMP and TIME values with six fractional digits, as MySQL
  stores them in JSON (`{"t": "2024-01-05 10:00:00.000000"}`); they were
  written as stored. DATE values and strings are unchanged.
- A scalar subquery that selects more than one column fails with MySQL's
  1241 "Operand should contain 1 column(s)"; its first column was used and
  the others ignored (`SELECT (SELECT id, v FROM s WHERE id = 1)`).
- `ALTER TABLE ... ADD CHECK (...)` without a constraint name works (it
  failed with "check constraint name is required"); the check is named
  `t_chk_N` past the highest N in use, as MySQL names it.
- `ALTER TABLE t RENAME TO t2, <other actions>` applies the rename last, as
  MySQL does; an action after the rename named the old table and the
  whole ALTER failed (`ALTER TABLE m RENAME TO m2, ALGORITHM=DEFAULT`).
- `MATCH ... AGAINST` returns InnoDB's relevance when a FULLTEXT index
  covers its columns (it was true/false), so `ORDER BY MATCH(...)
  AGAINST(...) DESC` ranks results and `SELECT MATCH(...)` prints MySQL's
  values (`0.22764469683170319`): each search term's count in the row
  times IDF squared, IDF = log10(rows / rows holding the term), summed in
  single precision. A term every row holds still matches.
- An expression choosing between a DATE and a DATETIME/TIMESTAMP column
  (`COALESCE(d, dt)`, `IFNULL`, `IF`, `CASE`, `GREATEST`/`LEAST`, and
  `MIN`/`MAX` of one) is a DATETIME, as in MySQL: its DATE values read
  `2024-03-10 00:00:00` (with the DATETIME's fractional digits), not
  `2024-03-10`.
- `TIME + INTERVAL n HOUR|MINUTE|SECOND|...` (and `DATE_ADD`/`DATE_SUB` of
  a TIME) is a TIME keeping the value's fractional digits, as in MySQL
  (`'-12:30:00.50' + INTERVAL 1 HOUR` is `-11:30:00.50`); it was NULL.
- `NEW.col` / `OLD.col` of a DECIMAL column in a trigger body keep the
  column's scale (`CONCAT('net=', NEW.net)` is `net=100.00`, was
  `net=100`).
- A stored program variable declared `DECIMAL(p,s)` keeps its scale in the
  statements it is used in (`DECLARE x DECIMAL(6,3) DEFAULT 1.5` reads
  `1.500`, `price * x` has scale s + 2), as in MySQL; `SHOW CREATE EVENT`
  reports the database's collation (it said utf8mb4_bin).
- `SELECT ... FOR SHARE` / `LOCK IN SHARE MODE` take shared row locks in
  a transaction, as InnoDB does: they took none. Shared locks of several
  transactions coexist; a write or FOR UPDATE of the row waits for them
  (NOWAIT fails with 3572, SKIP LOCKED skips the row), FOR SHARE waits for
  another transaction's exclusive lock, and a transaction holding the only
  shared lock upgrades it when it writes (two upgrading transactions
  deadlock, 1213).
- JSON integers past 2^53 stay exact: a JSON column kept
  `12345678901234567890` as the double `1.2345678901234567e19`, and
  JSON_EXTRACT / `->` returned such values (and 9007199254740993) as
  doubles. `JSON_TYPE` reports `UNSIGNED INTEGER` for integers past 2^63,
  as MySQL does.
- String functions of binary strings work on bytes: `REVERSE`, `LPAD`/
  `RPAD` and `SUBSTRING_INDEX` keep a BLOB's bytes (non-UTF-8 bytes became
  U+FFFD), `LOCATE`/`INSTR` count bytes, and `UPPER`/`LOWER` leave a BLOB,
  BINARY or VARBINARY value's case alone, as MySQL does.
- `SUBSTRING`, `LEFT` and `RIGHT` of a BLOB cut bytes; the value was read
  as UTF-8 text, so non-UTF-8 bytes came back as U+FFFD
  (`HEX(SUBSTRING(jpeg, 1, 2))` was `EFBFBDEFBFBD`, not `FFD8`).
- `UNIX_TIMESTAMP` of a `DATETIME(n)`/`TIMESTAMP(n)` column is a DECIMAL
  with n decimals (`1704067200.500`), as in MySQL; it was a double, which
  prepared-statement results printed as `1.7040672005e+09`.
- Warnings and strict conversion errors of multi-row INSERTs and LOAD DATA
  name their row, as MySQL does (`Out of range value for column 't' at row
  3`; every one said row 1, and LOAD DATA counts lines across its
  batches); a DECIMAL column refusing text reports an "Incorrect decimal
  value" (it said double); `ROW_COUNT()` after LOAD DATA is its affected
  rows (it read -1).
- `SET [SESSION] innodb_lock_wait_timeout = n` applies to the session's
  row lock waits (1205 after n seconds); it was accepted and ignored, so
  every wait lasted the server's 50 seconds.
- Negating the smallest BIGINT (`-v` of -9223372036854775808) fails with
  MySQL's 1690 instead of returning a double; a BIGINT column is BIGINT in
  result metadata even when its values are NULL (it was VARCHAR).
- A row holding a BLOB next to a BIGINT UNSIGNED past 2^63 or an exact
  DECIMAL (more than 15 digits) read those back as floats
  (`18446744073709551615` became `1.8446744073709552e19`; a later UPDATE of
  the row then failed with "out of range"). The binary row decoder keeps
  them exact, as the other row paths do.
- Prepared-statement (binary protocol) results: BIGINT UNSIGNED columns
  carry the UNSIGNED flag (values past 2^63 read as negative numbers);
  `LENGTH`, `INSTR`, `LOCATE`, `ASCII` and `UNICODE` return integers (they
  were DOUBLE); a DOUBLE column is DOUBLE even when its values are NULL
  (it was VARCHAR); and a DECIMAL times an integer parameter keeps the
  DECIMAL scale (`price * ?` with 2 prints `25.00`, was `25`).
- A window over groups ordered or partitioned by a group expression
  (`SUM(SUM(sal)) OVER (ORDER BY YEAR(hired))` with `GROUP BY
  YEAR(hired)`) treated every group as a peer, so a running total was the
  grand total on every row; such expressions get group columns too.
- In a grouped query an expression with an aggregate next to a window
  over aggregates (`SUM(v) * 100 / SUM(SUM(v)) OVER ()`, the share of
  the total) was NULL; the aggregate outside the window now reads its
  group's value.
- `COLLATION(x)` reports the collation the expression has, as MySQL does:
  a column's own (`binary` for numbers), an explicit `COLLATE`, the
  connection's for a literal, `binary` for NULL, the argument's through
  `UPPER`/`LEFT`/...; it returned the default collation for every string.
- The JSON path `$.*` (every member of an object) returns the members'
  values as an array in MySQL's key order (it returned the object), and
  `JSON_SEARCH(..., 'all', ...)` lists paths in MySQL's key order (shorter
  keys first, not alphabetical) with MySQL's text layout; JSON modifiers
  refuse `$**` like other wildcards.
- JSON-returning functions (`JSON_ARRAY`, `JSON_OBJECT`, `JSON_SET` and the
  other modifiers, `JSON_KEYS`, `JSON_ARRAYAGG`, `JSON_OBJECTAGG`) return
  MySQL's text: `", "` and `": "` separators and MySQL's key order, numbers
  as written (`[1, "a"]`, was `[1,"a"]`). Only the MySQL wire text was
  rewritten before, so `LENGTH`, `MD5`, `CONCAT` and comparisons of the
  result differed from MySQL, and embedded-API callers see the new layout.
- View columns in `information_schema.COLUMNS`, `DESCRIBE` and `SHOW
  COLUMNS` have MySQL's types: an expression column is typed by the view's
  body (`COUNT(*)` is `bigint NOT NULL DEFAULT '0'`, `SUM` of a
  `DECIMAL(8,2)` is `decimal(30,2)`; they read `text`), and a `SELECT *`
  view lists its table's columns (it was missing). Schema tools (Prisma,
  Atlas) introspect views from these.
- `ALTER TABLE ... MODIFY` errors for a value that does not convert name
  its row, as MySQL does (`Out of range value for column 'b' at row 3`);
  1264, 1292, 1366 and 1406 messages said row 1 whatever the row.
- Recursive CTEs follow `@@cte_max_recursion_depth` (default 1000, `SET
  [SESSION] cte_max_recursion_depth = n`) and fail past it with MySQL's
  3636 "Recursive query aborted after n iterations"; the limit was fixed,
  so no session could build a series past 1000 rows. A recursive CTE may
  hold up to a million rows (was 100,000).
- `a && b` is AND, as in MySQL (a parse error).
- In MySQL sessions `||` is logical OR, as in MySQL unless sql_mode has
  `PIPES_AS_CONCAT` (or `ANSI`). It concatenated, so `WHERE status = 'a'
  || status = 'b'` matched every row. The embedded API keeps `||` as
  concatenation (SQL standard).
- `ROW_COUNT()` after `EXECUTE` of a prepared INSERT/UPDATE/DELETE reports
  its rows (it read -1), and `LAST_INSERT_ID()` its generated id.
- `ALTER TABLE ... ALTER CHECK|CONSTRAINT name [NOT] ENFORCED` parses:
  NOT ENFORCED stops checking the constraint (the engine keeps no
  unenforced checks, as with `CHECK (...) NOT ENFORCED` at CREATE), and
  ENFORCED leaves it as it is.
- `IS_USED_LOCK(...) IS [NOT] NULL` in a SELECT without FROM is
  evaluated (it failed with "FUNCTION is_used_lock does not exist"), and
  `SET NAMES cs COLLATE c` makes `@@collation_connection` read c.
- `LIMIT 18446744073709551615` (MySQL's documented "all rows from the
  offset", sent by Laravel and Doctrine for an offset without a limit)
  works in SELECT, UPDATE and DELETE; it failed with "LIMIT must be a
  non-negative integer".
- DECIMAL columns read through a view keep their scale over the MySQL
  protocol (`SELECT total FROM v` printed `10`, MySQL `10.00`): views are
  typed by their bodies, `SELECT *` bodies and views of views included.
- Arithmetic with scalar subqueries has MySQL's DECIMAL scale:
  `(SELECT COUNT(*) FROM t) + (SELECT SUM(price) FROM t)` prints `47.50`
  and `SUM(v) / (SELECT SUM(v) FROM t) * 100` `70.588235`, where the
  values were printed as floats.
- A `BIT(n)` column refuses values past n bits with MySQL's 1406 "Data
  too long" (`BIT(4)` stored 16); non-strict writes store the largest
  value.
- A DATETIME/TIMESTAMP with fractional seconds in arithmetic is its exact
  number (`ts + 0` of `2024-01-01 00:00:00.123456` was
  `20240101000000.125`).
- A FROM clause naming two tables or views alike (`FROM u, u`,
  `u JOIN u`) fails with MySQL's 1066 "Not unique table/alias"; it ran as
  a cross product whose `u.col` references read one side. Aliases compare
  case-sensitively and a derived table may share a table's name, as in
  MySQL.
- `CAST(text AS JSON)` returns the document in MySQL's canonical form
  (`[1.50, 2e1]` is `[1.5, 20.0]`, keys ordered), as a JSON column stores it.
- `CAST(x AS CHAR)` takes the connection collation and a recursive CTE's
  columns keep their anchor's collations, so an ORDER BY of a recursive
  CTE's path column under a case-insensitive default sorts as MySQL does
  ('drama' before 'SciFi').
- `MATCH ... AGAINST` follows InnoDB's full-text rules. Natural language
  mode (and `WITH QUERY EXPANSION`, which now parses) matches rows holding
  any search word, where every word was required; words match whole
  (`'fox'` no longer finds `foxes`, `'user'` no longer finds `user_name`),
  and words shorter than 3 characters or in InnoDB's default stopword list
  never match. `IN BOOLEAN MODE` reads `+word`, `-word`, `~ < >`, `word*`,
  `"phrases"` and `(groups)`; `'+fox -quick'` returned rows holding quick.
  MATCH still evaluates to true/false, not a relevance score.
- `WITH ROLLUP` orders an ENUM group column by declaration position and a
  case-insensitive one folded, as MySQL does (rows came out in byte order).
- A stored function's results have its `RETURNS` type over the MySQL
  protocol: `RETURNS DECIMAL(10,2)` prints `0.50`, not `0.5`.
- `CREATE TABLE ... LIKE` keeps a `VIRTUAL` generated column virtual (the
  copy declared it `STORED`).
- A DECIMAL value chosen by `IF`, `CASE`, `COALESCE` or `IFNULL` next to a
  string literal branch is the decimal's text with its scale, as in MySQL
  (`COALESCE(price, 'n/a')` gives `'11.80'`, was `11.8`; also inside
  `CONCAT` and `GROUP_CONCAT`). `NULLIF(x, y)` has x's DECIMAL scale.
- Generated foreign key indexes follow InnoDB's rules. An index the
  engine created for a foreign key is dropped once another key covers it,
  even after its constraint was dropped (`CREATE INDEX mine ON d (pid)`
  after `DROP FOREIGN KEY g1` kept `g1` beside `mine`). `ALTER TABLE ...
  ADD FOREIGN KEY` that only generated indexes serve gets an index named
  after the new constraint, and the older generated index goes: dropping
  `fk_post` and adding `fk_post2` left SHOW CREATE TABLE with
  `KEY fk_post` (MySQL 8.4: `KEY fk_post2`), which schema diff tools
  reported as drift. A second unnamed key on the same column (Sequelize's
  `sync({ alter: true })`) keeps the existing index.
- A grouped query over a derived table, a union or a materialized CTE
  sorts case-insensitive columns folded: `ORDER BY name` put 'Zed' before
  'bob'.
- `GROUP_CONCAT(DISTINCT d)` writes DECIMAL values with their scale
  (`0.10,9.99,100.00`, was `0.1,9.99,100`), as the non-DISTINCT form did.
- `PI()` is a DOUBLE with 6 decimals in text results (`3.141593`, was
  `3.141592653589793`), as in MySQL.
- `JSON_PRETTY(NULL)` (and `JSON_MINIFY(NULL)`) is NULL; it returned an
  empty string.
- DECIMAL values with more significant digits than a float64 holds are
  exact. Before, they were stored as floats and silently changed:
  - `DECIMAL(30,10)` 12345678901234567890.0123456789 came back as
    12345678901234567168.0000000000;
  - `DECIMAL(36,18)` 1.123456789012345678 as 1.123456789012345700.

  Writes, storage, comparisons, index lookups, arithmetic, SUM/AVG,
  ROUND/TRUNCATE/FLOOR/CEIL/ABS and CAST AS DECIMAL keep every digit, as in
  MySQL. Through the embedded API such values are `query.Decimal`, an exact
  decimal text type; values with 15 significant digits or fewer are still
  float64.
- BIGINT UNSIGNED columns accept 2^63 .. 2^64-1 (18446744073709551615
  failed with 1264).
- DECIMAL results of 2^53 / 10^scale and above print exactly: ROUND(x, 11)
  of 1e12 printed 999999999999.99987792969.
- GROUP_CONCAT writes DECIMAL values with their scale (0.00, not 0).
- A NATURAL or USING join next to a parenthesized join group (`a NATURAL
  JOIN (b NATURAL JOIN c)`, `a JOIN (b JOIN c USING (id)) USING (id)`) joins
  on the common columns and lists them once, as MySQL does. It returned the
  cross join of both sides with every column. A common column that a side
  has twice is MySQL's 1052, and `CROSS JOIN ... USING (...)` parses.
- `LOAD DATA ... INTO TABLE t PARTITION (p, ...)` loads into the named
  partitions; a row routed elsewhere fails with 1748 (it was refused as
  unsupported).
- Statements report MySQL's warnings and notes. SHOW WARNINGS / SHOW ERRORS
  [LIMIT], SHOW COUNT(*) WARNINGS|ERRORS (a parse error before),
  @@warning_count / @@error_count, the warning count of OK and EOF packets
  and the UPDATE info ("Warnings: n") hold the last statement's conditions,
  with MySQL's codes and texts. The conditions reported are:
  - division by zero read as NULL (1365);
  - strings read as numbers (1292);
  - rows INSERT IGNORE skipped (1062, and the CHECK/FOREIGN KEY errors);
  - values a non-strict write stored as the nearest one (1264, 1265, 1048);
  - DROP TABLE/VIEW/PROCEDURE/TRIGGER IF EXISTS of a missing object and
    CREATE TABLE IF NOT EXISTS of an existing one (notes 1051, 1305, 1360,
    1050);
  - the error of a failed statement.

  SHOW WARNINGS was always empty.
- MySQL's partition selection, `t PARTITION (p1, p2)`, works in SELECT
  (FROM and joined tables), UPDATE, DELETE (single- and multi-table) and
  INSERT/REPLACE, also in stored procedure bodies: the statement reads or
  changes only the named partitions' rows, an INSERT row routed to another
  partition fails with 1748, an unknown partition is 1735 and a table
  without partitions 1747 (these were parse errors).
- `ALTER TABLE ... REMOVE PARTITIONING` and `ALTER TABLE ... PARTITION BY
  ...` on an existing table move every row to the new layout (both were
  parse errors).
- `information_schema.PARTITIONS.TABLE_ROWS` counts a partition's live rows;
  deleted rows were counted until vacuumed.
- An UPDATE that changes a row's partition value moves the row to its new
  partition, as in MySQL (it stayed in the old partition, so a later DROP
  or TRUNCATE PARTITION removed it), on disk and in-memory databases, and
  ROLLBACK moves it back; a value no partition takes fails with 1526.
- `ALTER TABLE ... REORGANIZE PARTITION p[, ...] INTO (...)` splits and
  merges RANGE/LIST partitions, moving their rows (splitting a MAXVALUE
  partition is how such tables gain partitions); it was a parse error.
  Partition errors go out with MySQL's codes (1481, 1493, 1505, 1507,
  1508, 1512, 1517, 1526).
- SHOW CREATE TABLE writes a partitioned table's partitioning clause as
  MySQL 8.4 does (`/*!50100 PARTITION BY RANGE (year(\`created\`)) ...
  */`, RANGE/LIST COLUMNS as `/*!50500 ...`), so dumps keep it; it was
  left out.
- `ALTER TABLE ... ADD PARTITION`, `DROP PARTITION` (with the partition's
  rows) and `TRUNCATE PARTITION [... | ALL]` work on RANGE/LIST
  partitioned tables, with MySQL's errors (duplicate name, non-increasing
  bound, dropping every partition); they were parse errors. Secondary
  indexes are rebuilt so values freed by removed rows can be reused. As
  in MySQL, they are not undone by ROLLBACK. REMOVE PARTITIONING and
  `FROM t PARTITION (p)` remain unsupported.
- MySQL's partitioning DDL parses and routes rows: RANGE over an
  expression (`RANGE (YEAR(created))`), `LESS THAN MAXVALUE` without
  parentheses, LIST with `VALUES IN (...)`, RANGE/LIST COLUMNS, `KEY ()`,
  LINEAR HASH/KEY, partition options and subpartition clauses (skipped).
  They were parse errors, so dumps of partitioned tables did not load.
  NULL goes to the first RANGE partition (it was refused), a value no
  partition takes fails with MySQL's 1526, INSERT ... SELECT routes each
  row, and information_schema.PARTITIONS reports rows per partition.
  `CHECK (...) NOT ENFORCED` is accepted (and not checked, as in MySQL).
- GROUP BY over a large table is about 20% faster: the parallel path
  decoded every row once sequentially to validate it before the workers
  decoded it again.
- DATE/DATETIME/TIME columns in number contexts are their numbers, as in
  MySQL: SUM/AVG of them add YYYYMMDD... values (they failed with "cannot
  add non-numeric values"), ABS/ROUND/... read them as numbers, MAX(d) + 0
  is 20240201, and AVG(d) is a DECIMAL of scale 4. A date-shaped string
  in arithmetic counts by its leading number (`'2024-01-31' + 0` is 2024;
  it was NULL).
- A string compared with a typed literal or temporal CAST (`=`, `<`,
  BETWEEN, IN) is read as a value of that type, as in MySQL:
  `'2024-3-5' = DATE '2024-03-05'` is true (the texts were compared).
- `a DIV b` is typed as an integer, so AVG(a DIV b) is a DECIMAL of scale
  4 (1.3333) and SUM(a DIV b) a DECIMAL, as in MySQL (they went out as
  doubles).
- BIN and OCT read their argument as a 64-bit unsigned number, as MySQL
  does (`BIN(-1)` is 64 ones, `BIN('12abc')` is 1100; they were '-1' and
  NULL), and `REPEAT('', n)` is '' for any n.
- ROUND and TRUNCATE with a digit count past a double's precision return
  x, below -308 return 0, and with a NULL count return NULL (they gave NULL
  or x). Each RAND(N) item of a statement has its own sequence
  (`RAND(5) = RAND(5)` is true).
- A UNION column whose branches are DATE and DATETIME is DATETIME, as in
  MySQL: DATE values read `1972-10-22 00:00:00` (top-level, derived and
  CTE set operations) and CREATE TABLE ... SELECT makes a datetime column
  (it made text). INT with DECIMAL is a DECIMAL of the larger scale.
- CAST(n AS DATE | DATETIME) reads numbers shorter than YYMMDD as MySQL
  does (`CAST(1111 AS DATE)` is 2000-11-11; it was NULL).
- GREATEST and LEAST compare every argument as a string when strings and
  numbers are mixed, as MySQL does (`GREATEST('11', 5, 2)` is 5); they
  compared as numbers.
- `GROUP_CONCAT(... ORDER BY n)` sorts by the n-th argument, as in MySQL
  (it sorted by the constant n), and `SHA2(x, NULL)` is NULL.
- RAND(N) is MySQL's deterministic generator: a constant seed starts one
  sequence per statement (so `ORDER BY RAND(42) LIMIT 10 OFFSET 20` pages
  are stable and identical to MySQL's), and RAND(col) seeds again on each
  row. The seed was ignored (every call was cryptographically random).
- A GROUP BY or ORDER BY position past the select list fails with MySQL's
  1054 "Unknown column 'n' in 'group statement'" / "... in 'order clause'"
  (was 1105 with the engine's wording).
- information_schema.COLUMNS.EXTRA reports a VIRTUAL generated column as
  `VIRTUAL GENERATED` (it read `STORED GENERATED`), and a child row whose
  parent table was dropped with FOREIGN_KEY_CHECKS=0 fails with MySQL's
  1452 naming the constraint.
- LPAD/RPAD that need padding with an empty pad string return `''`, as in
  MySQL 8.4 (they returned the input).
- A JSON value cast to CHAR or written to a text column (UPDATE, INSERT,
  INSERT ... SELECT) is its JSON text, as in MySQL: arrays and objects in
  MySQL's form (`[1, {"x": 2}]`; Go's `[1 map[x:2]]` was stored), strings
  quoted (`j->'$.k'` of "v" stores `"v"`), booleans `true`/`false`.
- JSON_SET applies every (path, value) pair (only the first was applied);
  JSON_KEYS(doc, path) lists the keys at path (the path was ignored);
  JSON_VALID(NULL) is NULL; `$[*]` of an empty array is NULL; the `$**`
  recursive wildcard is supported; CAST(x AS JSON) is typed JSON for
  clients (canonical text).
- Inside stored procedures, ROW_COUNT(), LAST_INSERT_ID() and
  FOUND_ROWS() read the body's own statements, as in MySQL (`UPDATE ...;
  SET n = ROW_COUNT();` gives the rows updated); they were -1 / 0.
- Over the MySQL protocol, a single-table UPDATE (and ON DUPLICATE KEY
  UPDATE) assigns its SET items left to right, each reading the values
  assigned before it, as MySQL does: `SET a = a + 10, b = a * 2` gives b
  the new a, and `SET b = a, a = b` does not swap. Every item read the old
  row (the SQL standard's rule, which the embedded API keeps; sessions opt
  in with `Session.SetSequentialUpdateSet`). Multi-table UPDATE reads the
  rows as they were, as in MySQL.
- information_schema.VIEWS.CHECK_OPTION reports CASCADED or LOCAL for views
  created WITH [CASCADED | LOCAL] CHECK OPTION (it was always NONE).
- DROP TRIGGER IF EXISTS of a missing trigger succeeds, and DROP TRIGGER
  of one fails with MySQL's 1360 "Trigger does not exist" (was 1105).
- `UPDATE ... SET c = DEFAULT` and `ON DUPLICATE KEY UPDATE c = DEFAULT`
  store the column's default (they stored NULL), `DEFAULT(col)` returns
  col's default there, and a NOT NULL column without a default fails with
  1364, as in MySQL.
- An expression default naming other columns, `DEFAULT (b + 1)`, reads the
  inserted row (it read the name as the string 'b'), also in the ADD
  COLUMN backfill, which failed with "Unknown column".
- CREATE TABLE ... SELECT copies a base-table column's DEFAULT and ON
  UPDATE, and makes an AUTO_INCREMENT column NOT NULL DEFAULT 0, as MySQL
  does; every default was lost.
- SOUNDEX keeps a first letter outside ASCII whole and as written, as
  MySQL does (`SOUNDEX('Ömer')` is `Ö560`, `SOUNDEX('ébène')` is `é150`);
  it wrote the first byte of the letter's UTF-8 form, an invalid string.
- Text written to a SET column is validated and normalized as in MySQL:
  members are stored in declaration order, once each, spelled as declared
  (`'hot,NEW,hot'` is `new,hot`), a numeric text names members by bits,
  and an unknown or empty part fails with 1265 "Data truncated" (non-strict
  sessions and INSERT IGNORE keep the members named). Such text was stored
  as given, `'bogus'` included.
- `%` and MOD of DECIMAL operands are exact (`10.99 % 1` is 0.99, was
  0.9900000000000002; `MOD(2.5, 0.1)` is 0, was 0.1) and typed with the
  larger scale; MOD of integers past 2^53 keeps every digit.
- `col + INTERVAL n unit` and `col - INTERVAL n unit` of a DATETIME(fsp)
  or TIMESTAMP(fsp) column holding fractional seconds returned NULL (the
  column was turned into its number, 20240501100000.123, before the
  INTERVAL applied); they now compute the date-time and keep the value's
  fractional digits, as DATE_ADD did and MySQL does
  (`2024-05-01 10:00:00.123` + 1 DAY is `2024-05-02 10:00:00.123`).
  UNIX_TIMESTAMP of such a column keeps its fraction too.
- `WITH RECURSIVE` works as a derived table's body, `FROM (WITH RECURSIVE
  t AS (...) SELECT ...) x`, as in MySQL 8: in FROM and JOIN, with a
  derived column list, inside subqueries, as an INSERT ... SELECT source
  and in views. It failed with "WITH RECURSIVE in a derived table is not
  supported". The inner CTE names shadow an enclosing statement's CTEs.
- JSON_OBJECT, JSON_ARRAY, JSON_ARRAYAGG and JSON_OBJECTAGG write a DECIMAL
  value with its scale, as MySQL does: `JSON_OBJECT('price', price)` of a
  DECIMAL(10,2) 10.5 is `{"price": 10.50}` (was `10.5`), and decimal
  literals and arithmetic over them keep theirs (`JSON_ARRAY(2.0*3)` is
  `[6.0]`). Integers, doubles and AVG results are unchanged; JSON columns
  still store numbers parsed from text as doubles (MySQL's rule for text).
- `START TRANSACTION READ ONLY` is enforced over SQL as in MySQL: writes
  inside it fail with 1792 "Cannot execute statement in a READ ONLY
  transaction."; the flag was parsed and ignored. WITH queries, CALL and DO
  are allowed in read-only transactions (writes inside a CALL still fail).
- ALTER TABLE ... MODIFY to an UNSIGNED (or ENUM) type over values it
  cannot hold fails with MySQL's 1264 "Out of range value for column 'b'
  at row N" in strict sessions and stores the nearest value otherwise; it
  failed with 1105 "an existing row violates its CHECK constraint" in
  both. 1264 messages keep their row number over the MySQL protocol.
- perf: UPDATE/DELETE ... ORDER BY ... LIMIT n on a table with a
  single-column primary key name the picked rows by `pk IN (...)`, which
  the key lookup serves before the WHERE's own index (`DELETE FROM posts
  WHERE status = 'draft' ORDER BY id LIMIT 50` on 80k rows: 529 ms ->
  14 ms): an OR of key equalities was evaluated on every row the status
  index returned.
- VALUES(col) inside a subquery of ON DUPLICATE KEY UPDATE is evaluated
  as MySQL 8.4 does (the proposed value in the subquery's WHERE, NULL in
  its select list); it failed with "unknown function: VALUES".
- INSERT naming a column the table lacks fails with MySQL's "Unknown
  column 'x' in 'field list'" (was "column 'x' does not exist in table
  't'"), and CREATE TABLE/VIEW of an existing name with "Table 't' already
  exists" (the message lacked the name).
- VARIANCE/STDDEV (and their POP/SAMP forms, also as window functions)
  use MySQL's recurrence, so results carry MySQL 8.4's digits
  (88.88888888888891, not 88.8888888888889).
- Select items assigning user variables are evaluated in ORDER BY order,
  as in MySQL 8.4: `SET @r = 0; SELECT id, @r := @r + 1 AS rnk FROM t
  ORDER BY score DESC` ranks the rows as returned (they were numbered in
  table order, before the sort). Single-table queries without grouping or
  an ORDER BY on a select alias are rewritten to read a sorted derived
  table.
- perf: pages of joined lists ordered by a main-table column (primary key
  or an indexed column such as created_at) with INNER or LEFT joins run
  the join over growing batches of main rows in that order until the page
  is full (`posts JOIN users ... ORDER BY p.created_at DESC LIMIT 20` on
  80k posts: 322 ms -> 1.6 ms); a WHERE on joined tables is allowed.
- perf: a page of a LEFT-joined list ordered by the main table's primary
  key (`... FROM posts p LEFT JOIN comments c ON ... WHERE p.status = ?
  ORDER BY p.id DESC LIMIT 20`) reads only the first LIMIT + OFFSET main
  rows in key order instead of joining and sorting every match (80k
  posts: 75 ms -> 1.1 ms). Applies when every join is a LEFT JOIN of a
  table and the WHERE reads the main table only.
- perf: a correlated EXISTS in a SELECT with LIMIT probes the inner
  column's index for its first outer rows (up to an eighth of the inner
  table) instead of building the whole inner result: Laravel's
  `whereHas(...)->paginate()` page over 80k posts went from 35 ms to
  under 2 ms. Statements reading every row (COUNT, no LIMIT) keep the
  one-pass semi-join.
- perf: `SELECT ... [WHERE ...] LIMIT n` without ORDER BY walks the table's
  keys in order and stops after n matching rows instead of copying and
  sorting the whole table first (`SELECT * FROM t LIMIT 1` on 80k rows:
  16 ms -> 0.01 ms); a WHERE that rarely matches gives up after 64 rows
  per wanted row and takes the scan.
- perf: `SELECT COUNT(*) FROM t WHERE col = value` on a single-column
  index counts the index entries instead of reading and decoding every
  matching row (80k rows, 26k matches: 19.6 ms -> 2.0 ms), for INTEGER
  columns compared with integers and plain text columns compared with
  strings (`countIndexEquality`); other shapes keep the row scan.
- TIME input 'D hh:mm:ss' may have several spaces after the day count, as
  in MySQL ('-10  1:22:33' is -241:22:33); it was invalid.
- TIME values past 99 hours or negative compare and sort as durations,
  as in MySQL: comparisons, BETWEEN, ORDER BY, MIN/MAX and indexed ranges
  of TIME columns put '100:00:00' after '24:00:00' and '-02:00:00' before
  '-01:00:00'; they compared as text.
- A session without strict mode (`SET sql_mode = ''`, as dumps of old
  databases use) stores dates with a zero month or day ('2012-00-00',
  '2012-05-00') as written, as MySQL does; they were stored as
  0000-00-00, losing the year and month. Strict sessions still refuse
  them (1292) and INSERT IGNORE there stores the zero date.
- A prepared CALL (COM_STMT_EXECUTE) sends every result set of the
  procedure too; binary result sets continue the command's packet
  sequence instead of restarting at 1.
- A CALL of a procedure that runs several SELECTs returns every result
  set, as in MySQL: over the MySQL protocol each is sent with
  SERVER_MORE_RESULTS_EXISTS and the CALL ends with an OK packet; the
  embedded API's `Rows` is the first result set and
  `Rows.NextResultSet()` the next ones. Only the last SELECT's rows were
  returned.
- Stored program handlers match every error by its MySQL number and
  SQLSTATE (`DECLARE CONTINUE HANDLER FOR 1136`, `FOR SQLSTATE '21S01'`,
  `FOR 1146`, ...); only SIGNAL, duplicate keys and foreign keys were
  recognized, so other errors ended the CALL. The MySQL protocol package
  registers its error mapping with `engine.SetRoutineErrorMapper`.
- `Exec("CALL p()")` of a procedure with a SELECT drops the result set
  instead of failing with "unsupported statement type".
- A CALL inside a stored program writes OUT/INOUT parameters back to the
  program's variables given for them, as in MySQL (`CREATE PROCEDURE
  incr(INOUT x INT) CALL inc(x)` left x unchanged), and CALL arguments may
  be subqueries (`CALL p((SELECT MAX(id) FROM t))` failed with
  "unsupported expression type").
- ALTER TABLE ... DROP FOREIGN KEY of a name the table has no foreign key
  for is always 1091 "Can't DROP 'fk'; check that column/key exists"
  (upgrade scripts skip it as already applied): a second drop of a key
  failed with "constraint fk is not a UNIQUE constraint" (the key's own
  index keeps its name) and a name used by another table's index with
  "constraint fk not found on table t".
- `SET timestamp = n` fixes the session's clock, as in MySQL: NOW(),
  UNIX_TIMESTAMP(), CURRENT_DATE, UTC_TIMESTAMP() and CURRENT_TIMESTAMP
  defaults return that time (fractions kept) until `SET timestamp =
  DEFAULT`, and @@timestamp reports it. It was accepted and ignored,
  so mysqlbinlog replays stored the replay time. UTC_TIMESTAMP/UTC_DATE/
  UTC_TIME now read the statement's clock instead of the wall clock.
- `ALTER TABLE t` without an action is a no-op, as in MySQL (a parse
  error); ALTER TABLE ... DROP INDEX/KEY of a missing key is 1091 "Can't
  DROP 'k'; check that column/key exists" (the message lacked the name);
  an empty table name is 1103 "Incorrect table name ''" (was 1105).
- A window over the groups of a join that orders or partitions by a
  grouped column the SELECT list leaves out (`SUM(SUM(id)) OVER (ORDER BY
  sex ...) FROM a JOIN b ... GROUP BY sex`) reads that column; it was NULL,
  so the window kept the groups' order and returned wrong running totals.
- `SELECT t.*, SUM(v) OVER (...) FROM (SELECT ...) AS t` (also `*` and
  CTEs) works: the window path over derived results failed with "invalid
  use of star expression".
- Window frame bounds may be placeholders in prepared statements, as in
  MySQL: `ROWS BETWEEN ? PRECEDING AND ? FOLLOWING` takes its offsets from
  the arguments (embedded API, COM_STMT_EXECUTE, SQL EXECUTE ... USING).
  The parser refused them.
- Set operations whose branches return different numbers of columns fail
  with MySQL's 1222 "The used SELECT statements have a different number
  of columns" (catalog.ErrSetOpColumnCount); the engine's own wording was
  sent as 1105.
- MySQL error codes for view DDL: CREATE INDEX on a view is 1347
  "'db.v' is not BASE TABLE" (was 1146), a view with two columns of one
  name is 1060 (was 1105), and CREATE VIEW ... SELECT ... INTO @v is
  refused with 1350 (it was accepted).
- Multi-table UPDATE and DELETE may write through single-table views, as
  in MySQL (`UPDATE t2, v1 SET v1.a = ... WHERE t2.x = v1.a`, `DELETE v1
  FROM t2, v1 WHERE ...`): the view's rows are joined as the view shows
  them and its base table is written. Computed view columns are 1348,
  TEMPTABLE views 1288. These statements failed with unknown-table
  errors.
- `ORDER BY n` / `GROUP BY n` whose n-th select item is a number literal
  works: `SELECT 5 FROM t ORDER BY 1` (also in views and derived tables)
  failed with "ORDER BY position 5 is not in select list".
- CREATE VIEW over a session's TEMPORARY table fails with MySQL's 1352
  "View's SELECT refers to a temporary table"; the view was stored over
  the temporary table's internal name and failed once the session ended.
- DROP VIEW of a base table fails with 1347 "'db.t' is not VIEW" (also
  with IF EXISTS), and of a missing view with 1051 "Unknown table
  'db.v'"; both were 1146.
- UPDATE and DELETE writing to a derived table fail with MySQL's 1288
  "The target table x of the UPDATE is not updatable" (an UPDATE of a
  derived table alone, SET of a joined derived table's column, a DELETE
  target naming one); they failed as parse errors or unknown tables.
- A parenthesized join may start with a derived table, as in MySQL:
  `FROM ((SELECT * FROM t1) AS a JOIN t2 ON ...)` failed to parse, and a
  derived table inside a parenthesized join that is not first in FROM
  was refused.
- A WITH clause may be followed by a parenthesized query, as in MySQL:
  `WITH c AS (...) (SELECT ... ORDER BY i DESC LIMIT 3) LIMIT 2`, also as
  a set operation's first operand. The parser required SELECT there.
- MySQL's `DELETE FROM a[.*], b[.*] USING <tables> [WHERE ...]` deletes
  from the listed tables like `DELETE a, b FROM <tables>`; the parser
  refused a target list after DELETE FROM, and `FROM t.*` lost its table
  name to the schema-qualifier stripping.
- A multi-table UPDATE may start with a derived table, as in MySQL:
  `UPDATE (SELECT k, SUM(a) AS a FROM src GROUP BY k) x, t SET t.c = x.a
  WHERE t.id = x.k` and `... x [LEFT] JOIN t ON ... SET ...` update t
  (the first base table). The parser refused them.
- UPDATE IGNORE leaves rows whose new values fail a CHECK constraint
  (3819) and changes the others, as MySQL does; the whole statement
  failed. INSERT IGNORE ... ON DUPLICATE KEY UPDATE skips a row whose
  insert or update fails a foreign key or CHECK instead of failing.
- Key parts and keys named after a column use the column's declared
  spelling, as in MySQL: with column `b`, `UNIQUE (B)` is key `b` over
  `b` in SHOW CREATE TABLE, SHOW INDEX, information_schema and duplicate
  key messages (`PRIMARY KEY (ID)` on column `Id` lists `Id`).
- INSERT ... ON DUPLICATE KEY UPDATE gives AUTO_INCREMENT values as
  MySQL 8.4 does: a row that becomes an update gives its value back to
  the next row, and a VALUES list reserves one value per row (with 'A'
  present, `VALUES ('A'), ('B'), ('A'), ('C')` stores B as 2 and C as 3,
  and the next insert gets 6). Each row used to consume a value.
- A VALUES row whose value count differs from the column list (or the
  first row) fails with 1136 naming that row ("... at row 2") before
  anything is inserted; every mismatch was reported as row 1.
- `UPDATE t SET pos = (@n := @n + 1) ORDER BY ...` evaluates SET row by
  row in ORDER BY order, as MySQL does, so the numbers follow the order.
  The values were computed while scanning in table order and only the
  writes were ordered.
- A single-table UPDATE checks its SET values before reading rows: an
  unknown or wrongly qualified column is 1054 "Unknown column 'x' in
  'field list'" (after the WHERE's check, before ORDER BY's), an
  aggregate 1111 and a window function 3593. Such statements succeeded
  when no row matched.
- `FROM t1, t2 NATURAL JOIN t3` (and USING joins after a comma) compares
  t2 with t3 only and lists t1's columns first in `SELECT *`, as MySQL
  does; t1's columns took part in the natural comparison, so a column t1
  shared with t3 filtered the rows, and came last.
- The comma binds less tightly than JOIN, as in MySQL: `FROM t1, t2 RIGHT
  JOIN t3 ON ...` is t1 CROSS JOIN (t2 RIGHT JOIN t3), so t3's unmatched rows
  pair with every t1 row; the RIGHT (or FULL) JOIN was applied to t1 x t2
  and gave them NULL t1 columns.
- AVG over a condition (`AVG(status = 'done')`, comparisons, IN, LIKE,
  BETWEEN, IS NULL, NOT, AND/OR) is a DECIMAL with scale 4 over the MySQL
  protocol, as in MySQL (0.3333); it was sent as a float
  (0.3333333333333333, and 0 or 1 for a group without a fraction).
- Bit operators (`|`, `&`, `^`, `<<`, `>>`, `~`) work on 64-bit unsigned
  integers and return BIGINT UNSIGNED, as in MySQL: `-1 | 0` is
  18446744073709551615 and `1 << 63` is 9223372036854775808 (both were
  negative), a shift by 64 or by a negative amount is 0 (a negative one
  was an error), a fractional operand is rounded, and a string reads as
  its leading number (`'3x' | 0` is 3; it was an error).
- sql_select_limit applies to a SELECT run through SQL-level PREPARE and
  EXECUTE, as to one sent directly; EXECUTE returned every row.
- ANALYZE/CHECK/CHECKSUM/OPTIMIZE/REPAIR accept TABLES as well as TABLE
  (`CHECK TABLES t1, t2`), as MySQL does; it was a parse error.
- CAST of a DATE, DATETIME or TIME value to a number (SIGNED, UNSIGNED,
  DECIMAL, ...) gives its number, as in MySQL: `CAST(d AS SIGNED)` is
  20060810, where it read the leading 2006 of the text.
- A string compared with a DATE, DATETIME or TIMESTAMP column is read as
  a date when it is written other than canonically (`'2001-2-5'`,
  `'2001/03/10'`, `'20010310010101'`, `'01-04-14'`), as MySQL does, in
  comparisons, IN lists, BETWEEN and index lookups. Such strings were
  compared as text and matched no row. A date-time with a time zone offset
  is accepted by a DATE column too (it was 1292).
- A window function in the WHERE of a SELECT, UPDATE or DELETE fails with
  MySQL's 3593 ("You cannot use the window function 'rank' in this
  context."); it was computed as if its window held only the current row.
- A window function inside an expression of a SELECT without FROM
  (`SELECT CONCAT(ROW_NUMBER() OVER (), 1)`) is computed over MySQL's
  one-row DUAL; it read NULL.
- Window functions over aggregates return MySQL's results. Inside a
  window over grouped rows, an aggregate of an expression (`SUM(c / d)`)
  or an expression over an aggregate (`SUM(c) * 2`) used to read NULL.
  A query whose only aggregates are inside windows
  (`RANK() OVER (ORDER BY AVG(a))`, `SUM(MAX(a)) OVER ()`) is one group,
  where it returned a row per table row.
- Errors for drops a foreign key prevents (DROP TABLE, TRUNCATE, DROP
  COLUMN) name the constraint by MySQL's generated `t_ibfk_N` name when it
  has none, instead of "<unnamed>" (or an empty name in the TRUNCATE
  message). DROP COLUMN of a column a foreign key uses or references
  fails with MySQL's 1828/1829 message instead of 1105.
- A foreign key whose parent table does not exist fails with MySQL's 1824
  "Failed to open the referenced table 'x'" in CREATE TABLE and ALTER TABLE
  ADD FOREIGN KEY while FOREIGN_KEY_CHECKS=1, and is accepted by both with
  checks off (dumps create tables in any order). CREATE TABLE used to
  accept it always and ALTER TABLE to refuse it always. Programs that
  create a child table before its parent must turn the checks off first,
  as with MySQL. Replicas apply replicated statements without foreign key
  checks: the master checked them.
- In ON DUPLICATE KEY UPDATE, VALUES(j), new.j and EXCLUDED.j of a JSON
  column are JSON values, so `JSON_OBJECT('k', VALUES(j))` embeds the
  document as MySQL does instead of a JSON string. A row alias without ON
  DUPLICATE KEY UPDATE (`INSERT INTO t VALUES (1) AS n`) is accepted, as in
  MySQL; it was a parse error.
- An AUTO_INCREMENT primary key of a small integer type (TINYINT,
  SMALLINT, MEDIUMINT, signed or UNSIGNED) whose counter has passed the
  type's largest value takes that largest value, as in MySQL, so the INSERT
  (and REPLACE) fails with a duplicate key (1062) once a row holds it. The
  generated value was used as the row's key while the column stored it
  clamped, so a non-strict INSERT stored a second row with the same primary
  key value (two rows with `a = 127`); strict sessions got 1264.
- INSERT IGNORE through a WITH CHECK OPTION view skips the rows the view
  would not show, and UPDATE IGNORE leaves the rows a change would take out
  of it, as MySQL does; both failed the whole statement with 1369.
- A single-table UPDATE or DELETE whose WHERE names a column its table does
  not have, or qualifies a column by another table (or by the table's name
  when it has an alias), fails with MySQL's 1054 "Unknown column 'x' in
  'where clause'" before any row is read. The name was only noticed when a
  row reached it, so `DELETE FROM t WHERE typo = 1` on an empty table, or
  one whose other conditions ruled every row out first, succeeded. An
  aggregate in the WHERE of a SELECT, UPDATE or DELETE (outside a
  subquery) fails with 1111 "Invalid use of group function" instead of
  unrelated errors.
- DELETE with ORDER BY deletes its rows in that order, as MySQL does, so
  `DELETE FROM tree ORDER BY id DESC` (children before the parents a
  self-referencing foreign key points to) works instead of failing with a
  foreign key error. With LIMIT the ORDER BY now also orders the deletes.
- UPDATE/DELETE ... LIMIT on a table without a primary key, whose WHERE an
  index serves, changed no row on a disk database (`UPDATE t SET b = 1
  WHERE a = 1 LIMIT 1` reported 0 rows): the counting predicate that picks
  the rows was consulted by the index path's read-recording probe first.
- A single-table UPDATE with ORDER BY writes its rows in that order, as
  MySQL does, so `UPDATE t SET id = id + 1 ORDER BY id DESC` and the same
  shift over a UNIQUE column work instead of failing with a duplicate key.
  A UNIQUE value held by another row the statement also updates is checked
  when the row is written, not while scanning. Without ORDER BY rows are
  still written in table order, and such a shift fails as in MySQL. SET
  expressions with user variable assignments are still evaluated in table
  order.
- `SELECT *` over chained NATURAL and USING joins lists columns in MySQL's
  order: at each join the joined columns come first, then the left side's
  other columns, then the right side's (the right side's first for a RIGHT
  JOIN), and a NATURAL join matches the columns of the whole left side, not
  only of the table just before it. Joined columns of every step used to
  come first, and a four-way NATURAL chain returned a wrong column set.

- **CREATE TABLE ... SELECT types date/time expressions.** A column computed
  by a date or time expression (`NOW()`, `CURDATE()`, `d + INTERVAL 1 DAY`,
  `TIME(ts)`) is created as DATETIME, DATE or TIME, from the values, as
  MySQL does; such columns were TEXT. String expressions remain TEXT (MySQL
  computes a VARCHAR length from the expression's types, which the engine
  does not track).

- **WITH CHECK OPTION is enforced.** A row written through a view created
  WITH [CASCADED | LOCAL] CHECK OPTION (INSERT, INSERT ... SELECT, UPDATE)
  must be one the view shows, counting the WHERE of every view under it, or
  the statement fails with MySQL's 1369 "CHECK OPTION failed 'db.v'" and
  writes nothing. The option used to be accepted and ignored. LOCAL is
  checked like CASCADED, and a refused INSERT does not consume an
  AUTO_INCREMENT value (MySQL's does).

- **`sql_select_limit` is honored.** With `SET sql_select_limit = n`
  (`mysql --safe-updates` sets 1000), a top-level SELECT or set operation
  without its own LIMIT returns at most n rows, as in MySQL; subqueries,
  CREATE TABLE ... SELECT and INSERT ... SELECT are not limited, and
  `@@sql_select_limit` reads the session's value. It used to be accepted
  and ignored.

- **Updatable views.** INSERT, UPDATE and DELETE may name a view whose rows
  map one to one to rows of a single base table (or of such a view): the
  write runs against the base table, with the view's columns mapped to the
  columns they select and the view's WHERE added, so only rows the view
  shows change. A view computing a column takes no INSERT (1471) and
  refuses writes to that column (1348); in SET and WHERE such a column
  reads as its expression. Views created with ALGORITHM=TEMPTABLE, or with
  joins, grouping, aggregates, DISTINCT or LIMIT, are not updatable (1288),
  and `information_schema.VIEWS.IS_UPDATABLE` says so. Such writes used to
  fail with "Table ... doesn't exist". WITH CHECK OPTION is accepted but
  not enforced, and multi-table UPDATE/DELETE through views is not
  supported. CREATE VIEW now refuses duplicate column names (1060) and,
  over base tables, unknown columns (1054) when the view is created; DROP
  VIEW accepts RESTRICT/CASCADE and view names may be schema-qualified.

- **`SELECT v.*, other items FROM view` no longer drops the other items.**
  Over a view that is inlined (a simple single-table view), a select list
  starting with a star was replaced by the view's columns, so every item
  after the star was silently dropped: `SELECT v.*, 5 FROM v` and
  `SELECT *, (SELECT ...) FROM v` returned the view's columns only. The star
  now stands for the view's columns in place.

- **An index named like a type keyword inside CREATE TABLE.** `KEY
  timestamp (timestamp)` or `INDEX date (d)` inside CREATE TABLE was read as
  a column named KEY (or INDEX) of that type, which added a column and lost
  the index, so INSERTs listing the table's columns failed with 1136. Such
  elements are now indexes, as in MySQL; a column named key with a sized
  type (`key TIMESTAMP(6)`) is still a column.

- **ENUM/SET members lose trailing spaces; numbers that are no ENUM
  position are refused.** As in MySQL, ENUM and SET members (and an ENUM/SET
  DEFAULT) are stored without trailing spaces, so `ENUM(' ', 'b ')` has the
  members '' and 'b' and a value written as 'b ' is 'b'. The members kept
  their spaces, so 'b ' was refused by the type's implied check and that
  check showed in SHOW CREATE TABLE as a named CHECK. A number written to
  an ENUM that is no member's position (0 included) is now MySQL's 1265 in
  strict mode and the error value '' outside it; it was stored as the text
  '0'. Known difference: when '' is itself a member, the error value reads
  that member's position, where MySQL reads 0.

- **A left-out primary key with a DEFAULT is keyed by its default.** An
  INSERT that left out a single-column primary key whose column has a
  DEFAULT (and no AUTO_INCREMENT) stored the default in the row but keyed
  the row by a generated number: with `a INT NOT NULL DEFAULT 0 PRIMARY
  KEY`, `INSERT INTO t () VALUES ()` stored a = 0 under key 1, so a later
  row with a = 1 was refused as a duplicate and a second default row was
  accepted. The row is now keyed by the default, as MySQL does. Tables
  written that way before keep their keys; CHECK TABLE reports them and
  REINDEX moves them.

- **SELECT DISTINCT over grouped results; DISTINCTROW; NOT NULL over NULLs;
  DEFAULT NULL on NOT NULL columns.** `SELECT DISTINCT ... GROUP BY` over a
  join ignored the DISTINCT, and over one table it also compared the hidden
  HAVING/ORDER BY columns, so equal rows came back repeated. `DISTINCTROW`
  (MySQL's synonym of DISTINCT) is accepted; it was read as a column name.
  `ALTER TABLE ... MODIFY/CHANGE col ... NOT NULL` over a column holding
  NULLs stores the type's implicit default outside strict mode (0, '',
  '0000-00-00') and fails with MySQL's 1138 "Invalid use of NULL value" in
  strict mode; it failed with an engine error in both. `DEFAULT NULL` on a
  NOT NULL column (CREATE TABLE, ALTER COLUMN ... SET DEFAULT NULL) is
  refused with 1067, as MySQL does; it was stored.

- **Safe update mode (`sql_safe_updates`).** With `SET sql_safe_updates =
  1` (MySQL Workbench's default, `mysql --safe-updates`), an UPDATE or
  DELETE without LIMIT must use, in its WHERE, a key column of each table
  it writes (the first column of the primary key or of an index, compared
  directly, not inside an expression); otherwise it fails with MySQL's
  1175 and writes nothing. The switch used to be accepted and ignored, so a
  session relying on it could update or delete every row. TRUNCATE is not
  checked, as in MySQL. `@@sql_safe_updates` reads the session's value.

- **`UPDATE t SET unknown_column = ...` is error 1054.** It was sent as
  1072 "Key column 'x' doesn't exist in table" (an index error); it is now
  MySQL's 1054 "Unknown column 'x' in 'field list'".

- **DELETE/UPDATE with an unknown ORDER BY column no longer writes every
  row.** A single-table DELETE or UPDATE with ORDER BY but no LIMIT dropped
  the ORDER BY unread, so `DELETE FROM t ORDER BY typo` deleted every row
  and `UPDATE t SET ... ORDER BY typo` updated every row. Such statements
  now fail with MySQL's 1054 "Unknown column 'typo' in 'order clause'"
  before writing anything. A scalar subquery returning several rows is now
  reported as MySQL's 1242 "Subquery returns more than 1 row".

- **SUM/AVG of FLOAT(M,D) and DOUBLE(M,D) columns keep their decimals in
  text results.** As in MySQL, `SUM` of such a column is written with D
  decimals (`51.80`) and `AVG` with D+4 (`12.950000`); they were sent
  without a scale (`51.8`, `12.95`). MIN/MAX already kept the column's.

- **GROUP BY a select alias in a join groups by the aliased expression.**
  `SELECT b.pk AS f, SUM(...) FROM a JOIN b ... GROUP BY f` grouped by the
  first table's column of the same underlying name, or not at all, and
  returned a row per joined row; `GROUP BY f1, f2` over `a.col1 AS f1,
  b.col1 AS f2` grouped by a.col1 only. A GROUP BY name that is a select
  alias and no column of the joined tables now groups by the alias's
  expression; a name that is also a table column still groups by the
  column, as MySQL searches the FROM tables first.

- **Wrong results from HAVING/ORDER BY aggregates over expressions; DISTINCT
  over grouped derived tables.** Aggregates in HAVING and ORDER BY that the
  SELECT list does not compute were matched by function and column name
  only, so `SUM(y.v <= x.v)` and `SUM(y.v >= x.v)` (both read as "SUM(*)")
  were one value, and a HAVING testing both tested the first twice; the
  classic median query over a self-join returned wrong numbers. Aggregates
  are now matched by their whole argument (expression text, or column and
  table). `SELECT DISTINCT ... GROUP BY` over a derived table or view
  ignored the DISTINCT and returned repeated rows.

- **CHAR() works in lower case again and returns bytes.** `char(...)`
  written in lower or mixed case failed with "FUNCTION char does not exist"
  since CHAR(... USING charset) support was added; it is fixed. CHAR(N)
  now returns N's bytes as MySQL does (`CHAR(256)` is 0x0100, `CHAR(200)`
  one byte 0xC8, `CHAR(0xC3A9 USING utf8mb4)` is 'é'); it used to read N
  as a Unicode code point (SQLite's char()), so values from 128 up gave
  different bytes.

- **Named conditions and ALTER PROCEDURE/FUNCTION.** Stored programs may
  declare `DECLARE name CONDITION FOR {error number | SQLSTATE 'xxxxx'}`
  and use the name in `DECLARE ... HANDLER FOR name` and `SIGNAL name`.
  `ALTER PROCEDURE|FUNCTION name characteristic ...` is accepted; it checks
  that the routine exists (1305) and changes nothing, since routines run
  with the caller's privileges and keep no characteristics. A missing
  stored function is reported as `FUNCTION db.f does not exist`.

- **Trigger bodies and session variables; bodies without BEGIN over the
  MySQL protocol; N'...' strings.** A trigger body now reads and sets the
  user variables of the session whose statement fires it (`FOR EACH ROW SET
  @sum = @sum + NEW.amount`), as MySQL does; such SETs failed with
  "unsupported trigger statement type". A CREATE TRIGGER, PROCEDURE,
  FUNCTION or EVENT run while the session has user variables keeps `@v` in
  its body; it used to freeze each `@v` to its value at creation time (until
  the next restart reloaded the original text). Over the MySQL protocol, a
  routine or trigger body that is one compound statement without BEGIN
  (`FOR EACH ROW IF ... END IF`, `WHILE ... END WHILE`, `REPEAT`, `LOOP`,
  `CASE`) is no longer split at its first semicolon. `N'text'` (a national
  character string) is a string literal.

- **INSERT column rules.** An INSERT or REPLACE that names a column twice
  (`(a, a)`, `SET a = 1, a = 2`) now fails with 1110 "Column 'a' specified
  twice"; the last value used to win silently. A column name inside a value
  reads the row being built, as in MySQL: the value given earlier in the
  list, else the column's default (`INSERT INTO t SET a = 1, b = a + 1`,
  `VALUES (a + 2)`); it used to fail with "Unknown column". `ROW_COUNT()`
  after a SELECT is -1, and EXECUTE/DEALLOCATE of an unknown prepared
  statement is error 1243.

- **Multi-table UPDATE IGNORE.** `UPDATE IGNORE a, b SET ...` and `UPDATE
  IGNORE a JOIN b ... SET ...` now skip a row whose change a UNIQUE key or a
  foreign key refuses and update the others, as single-table UPDATE IGNORE
  already did. The IGNORE used to be dropped, so the first such row failed
  the whole statement.

- **UPDATE may move a row onto a deleted row's primary key.** Changing a
  primary key to a value whose row had been deleted failed with a
  duplicate key error (1062): the deleted row's tombstone was taken for a
  live row. This applied to single and composite keys, in autocommit and
  in transactions (where the transaction's own DELETE of the key did not
  free it either). Only a live row now holds a key.
- **INSERT ... SELECT ... ON DUPLICATE KEY UPDATE reads the SELECT's
  columns.** Assignments may name columns of the SELECT's tables
  (`UPDATE n = a + 10`, `n = t1.b + t2.c2`, `n = x.b` for an alias), as in
  MySQL: a name only the target table has reads the existing row, a name
  only the SELECT's tables have reads the source row, and a name both have
  is error 1052. These used to fail with "Unknown column". ON DUPLICATE KEY
  UPDATE into a table without a PRIMARY or UNIQUE key now inserts the rows
  instead of failing.
- **ISO 8601 date-times.** DATE/DATETIME/TIMESTAMP values may be written
  as `20030102T131415` and with leading zeros in their parts
  (`2003-003-03`), and DATETIME/TIMESTAMP values may end with a time zone
  offset from -14:00 to +14:00 (`2024-05-06T07:08:09+02:00`). Such a value
  is stored converted to the session's time zone, as MySQL 8 does. A
  comparison of a date column with an ISO string ('...T...') reads it as
  that date-time, so `t = '2001-01-01T01:01:01'` finds the row.

- **Column names are checked like MySQL's.** Column names are
  case-insensitive, so `CREATE TABLE t (a INT, A INT)`, a `CREATE TABLE ...
  SELECT` with two columns named alike (declared or selected) and `ADD
  COLUMN A` next to an existing `a` now fail with 1060 "Duplicate column
  name". Both columns used to be created, one shadowing the other. A
  column name that is empty or ends with a space is 1166 "Incorrect column
  name", and an AUTO_INCREMENT column with a DEFAULT is 1067.
  `@@warning_count` and `@@error_count` read 0 instead of NULL.

- **TIME columns store and compare times.** A TIME or TIME(fsp) column now
  stores MySQL's TIME of the value written, as `[-]HH:MM:SS[.frac]` with
  fsp digits: `'4:3:2'` is `04:03:02`, `'10:00'` is `10:00:00`, `93000` is
  `09:30:00`, `'1 2:3:4'` is `26:03:04`. A value that is not a time
  (`'abc'`, `'25:61:00'`) or lies outside -838:59:59..838:59:59 is error
  1292 in strict mode; otherwise the nearest time is stored. Comparisons of
  a TIME column with a string or a number (=, <, >, IN, BETWEEN, index
  lookups) compare times, so `t = '9:00'` finds `09:00:00`. TIME columns
  used to keep the text as written, so they sorted and compared as text
  (`'9:00'` after `'10:00'`). Rows written before keep their text; an
  `ALTER TABLE ... MODIFY col TIME` rewrites them.

- **ALTER TABLE ... MODIFY/CHANGE checks existing rows; TEXT/BLOB byte
  limits; atomic ALTER without a WAL.** A MODIFY or CHANGE that narrows a
  column now converts every existing value as a write to the new type
  would. In strict mode a value that does not fit fails the statement and
  leaves the table unchanged (`Data too long`, `Out of range`, `Incorrect
  date value`, `Incorrect integer value`: 1406, 1264, 1292, 1366). Without
  strict mode the nearest value is stored, as MySQL does. Values used to be
  kept as they were, longer or larger than the column allowed.
  TINYTEXT/TINYBLOB (255 bytes), TEXT/BLOB (65,535), MEDIUMTEXT/MEDIUMBLOB
  (16,777,215), TEXT(n)/BLOB(n) and VARBINARY(n) now enforce their byte
  length on every write: error 1406 in strict mode, otherwise the value is
  cut (text keeps whole characters). Applications that stored longer values
  in these columns will now get errors in strict sessions; widen the
  column (for example to MEDIUMTEXT or LONGTEXT) if the data needs it.
  On `:memory:` databases a failing ALTER TABLE is now undone as a whole,
  as it already was on disk databases: the actions before the failing one,
  and the rename half of a CHANGE, used to stay applied.

- **ALTER VIEW, chained named windows and ALTER TABLE ... ORDER BY.**
  `ALTER [ALGORITHM = ...] [DEFINER = ...] [SQL SECURITY ...] VIEW v
  [(cols)] AS query` replaces the definition of an existing view (error 1146
  when there is none); its definition is stored as the equivalent
  `CREATE OR REPLACE VIEW`. A named window may extend another one
  (`WINDOW w1 AS (ORDER BY a), w2 AS (w1 ROWS ...)`). `ALTER TABLE t ORDER
  BY col` is accepted and has no effect: rows have no physical order that a
  query without ORDER BY could rely on. It must be the last action of the
  statement.

- **Unquoted identifiers may hold `$` and non-ASCII letters.** As in MySQL,
  table, column, alias and user variable names written without backticks may
  contain `$` and any character from U+0080 up (`c$fundstate`, `tü`,
  `größe`). Such names used to fail with "illegal token". Names are still
  case-insensitive; non-ASCII names are compared after Unicode lowercasing.

- **More syntax parses:** `CREATE VIEW ... WITH [CASCADED | LOCAL] CHECK
  OPTION` (accepted; views are not updatable here, so there is nothing to
  check), `CHAR(n, ... USING charset)`, and `VALUES ROW(...)` / `TABLE t`
  inside `ANY` / `SOME` / `ALL (...)`.
- **Invalid column DEFAULTs are refused** (MySQL's 1067 "Invalid default
  value for 'c'", in every sql_mode): a literal DEFAULT the column cannot
  hold (`DATE DEFAULT '1962-03-32'`, `INT DEFAULT 'abc'`, `VARCHAR(3)
  DEFAULT 'abcd'`, an ENUM default outside its members) fails CREATE
  TABLE, ADD COLUMN, MODIFY and ALTER COLUMN SET DEFAULT; it was stored.
  Zero dates (`DEFAULT '0000-00-00'`) stay allowed.
- **Unqualified columns of parenthesized join groups** resolve: a name
  only one table inside a group has, and no table outside, reads that
  column (`(t1, t2) JOIN (t3, t4) ON a < z`); only `alias.column` worked.
- **CREATE/ALTER TABLE refuse the types MySQL refuses:** CHAR/BINARY over
  255 (1074), DECIMAL precision over 65 (1426), a scale over 30 (1425)
  and a scale larger than the precision (1427). They were accepted.
- **UPDATE/DELETE ... ORDER BY ... LIMIT on tables without a primary
  key** works (it failed with "requires a primary key"): the picked rows
  are matched by their values, at most as many rows of each value as were
  picked (`Catalog.LimitedRowsPredicate`).
- **Multi-table UPDATE with unqualified SET columns** (`UPDATE t1, t2 SET
  f1 = 3, f2 = 3`) updates the joined table that has the column; a column
  several of the tables have is MySQL's 1052, an unknown one 1054 (it
  was reported as 1072).
- **CREATE TABLE shapes from MySQL's tests:** `CREATE TABLE t (SELECT
  ...) UNION (SELECT ...) LIMIT n` (a parenthesized query as the source),
  a bare `KEY` column attribute (PRIMARY KEY), the `LONG` / `LONG
  VARCHAR` (MEDIUMTEXT) and `LONG BYTE` / `LONG VARBINARY` (MEDIUMBLOB)
  types, and `TEXT(n)` / `BLOB(n)` reported as the smallest type that
  holds n characters or bytes (`BLOB(250)` is tinyblob, `TEXT(70000)`
  mediumtext).
- **More statement shapes from MySQL's test suite parse or work:**
  `CREATE TABLE t [table options] [AS] SELECT ...` with options and no
  column list (`CREATE TABLE t ENGINE=InnoDB SELECT ...`), `UNION
  DISTINCT` / `INTERSECT DISTINCT`, `DROP TABLES`, `ALTER TABLE ... ADD
  [COLUMN] (c1 ..., c2 ...)`, the `INTERVAL(N, N1, N2, ...)` function,
  `DIV` of date/time columns and strings (`dt DIV 1`, `'2024-01-31' DIV
  1` is 2024), and `CAST(... AS DATE|DATETIME|TIME) + 0` as numbers.
- **An index named like a table no longer corrupts the table.** An index
  whose catalog name equals a table's name (an unnamed UNIQUE on column
  `zz` of table `zz`, `CREATE INDEX k ON k (...)`) shared the table's
  entry in the transaction's tree cache, so COMMIT wrote the index entries
  into the table's tree and every later read of the table failed with
  "failed to decode row". Index trees now have their own cache keys
  (`indexCacheKey`). Found running MySQL's mysql-test/t/insert. A table
  damaged this way by an earlier version keeps the stray entries and still
  fails to read; it has to be recreated from a backup.
- **String functions from MySQL's func_str tests:**
  - `SUBSTRING_INDEX` with a count past BIGINT (9223372036854775807,
    18446744073709551615) crashed the query with "slice bounds out of
    range"; counts are clamped and rounded (1.6 is 2), as in MySQL;
  - LEFT/RIGHT/SUBSTRING/LOCATE clamp huge positions and lengths instead
    of overflowing, `SUBSTRING('ab', -3)` is '', `LOCATE` with a position
    below 1 is 0, and LEFT/RIGHT/LPAD/RPAD with a NULL length are NULL;
  - REPEAT, LPAD, RPAD and SPACE past the result size limit return NULL
    (MySQL's answer past max_allowed_packet) instead of an error, and a
    negative LPAD/RPAD length is NULL;
  - `UNHEX` of an odd-length string pads a leading 0 (`UNHEX('123')` is
    0x0123); `BENCHMARK` of a NULL or negative count is NULL;
  - `a SOUNDS LIKE b` and the `ROW(a, b, ...)` constructor parse.
- **Compound INTERVAL units and more date forms** (from MySQL's
  mysql-test/t/func_time and type_decimal):
  - `INTERVAL '1:30' HOUR_MINUTE`, `'1 2' YEAR_MONTH`, `'1 1:1:1'
    DAY_SECOND`, `'1.5' SECOND_MICROSECOND` and the other compound units
    work in DATE_ADD/DATE_SUB and date arithmetic (they did not parse);
    parts missing on the left count as zero and a malformed value is NULL,
    as in MySQL;
  - a date result past year 9999 is NULL, FROM_UNIXTIME of a negative
    number is NULL and UNIX_TIMESTAMP before 1970 is 0;
  - dates with any punctuation between their parts and two-digit years
    are read as MySQL does (`CAST('2006.1.1' AS DATE)`,
    `YEAR('98-02-03')` is 1998), on write too;
  - ROUND/TRUNCATE of a DECIMAL keep at most its scale (`ROUND(1.5, 3)`
    is 1.5) and all of it when the digits argument is not a constant;
  - SHOW CREATE TABLE and information_schema write `DECIMAL` as
    `decimal(10,0)` and `NUMERIC(5)` as `decimal(5,0)`.
- **Shapes from MySQL's own test suite** (mysql-test/t/func_like,
  func_if, func_misc, case, func_regexp run on both servers):
  - a generated column or CHECK with `LIKE ... ESCAPE` works (its stored
    text was written as `(a LIKE b) ESCAPE 'c'`, which did not parse
    back: the column was refused; such stored CHECK texts are repaired on
    load), and SHOW CREATE TABLE writes it in MySQL's canonical form;
  - `ESCAPE` takes any single character (`ESCAPE 'й'`);
  - `INSERT t VALUES ...` without INTO, `DROP VIEW v1, v2 [RESTRICT |
    CASCADE]` (dropping none when one is missing, unless IF EXISTS), and
    `BINARY NULL` / `BINARY -x` parse;
  - INET_ATON takes MySQL's short forms ('127.1' is 127.0.0.1);
  - IF() and CASE keep their result branches' collation, so ORDER BY,
    GROUP BY and DISTINCT over them on a case-insensitive column fold.
- **MySQL's own help examples agree.** Running the SELECT examples of
  MySQL 8.4's help tables on both servers found, and these now follow
  MySQL:
  - temporal function values are numbers in arithmetic (`CURDATE() + 0`
    is 20261110, `SEC_TO_TIME(2378) + 0` is 3938; it was an error);
  - `!` is logical NOT with unary-operator precedence (`! (1+1)` is 0,
    `! 1+1` is 1; it did not parse);
  - `ATAN(y, x)` is the two-argument arctangent, and math functions read
    a string argument as its leading number (`ASIN('foo')` is 0);
  - `REGEXP_REPLACE` honors position, occurrence and match type;
  - `NOW(fsp)`, `CURTIME(fsp)`, `UTC_TIMESTAMP(fsp)`, `SYSDATE(fsp)` and
    their synonyms give fractional seconds (precision above 6 is 1426);
  - `UNIX_TIMESTAMP` keeps the fraction of a date-time written with one;
  - `CHAR()` rounds numbers and reads strings as their leading integer;
    `TIME_FORMAT`'s `%k` and `%l` are unpadded;
  - doubles below 1e-15 are written in exponent form, GREATEST/LEAST of
    DECIMAL arguments keep their scale, and `-FALSE` is 0, not -0.
- **More MySQL builtins**, found by probing every function MySQL 8.4's
  help tables list: AES_ENCRYPT/AES_DECRYPT (aes-128-ecb with MySQL's key
  folding, byte-identical to MySQL), RANDOM_BYTES, INET6_ATON/INET6_NTOA,
  IS_IPV4, IS_IPV6, IS_IPV4_COMPAT, IS_IPV4_MAPPED, TO_SECONDS, UUID_SHORT,
  FORMAT_BYTES, FORMAT_PICO_TIME, LOCALTIME()/LOCALTIMESTAMP() with
  parentheses, NAME_CONST, BENCHMARK, CURRENT_ROLE, JSON_STORAGE_FREE,
  PS_CURRENT_THREAD_ID/PS_THREAD_ID, ICU_VERSION and LOAD_FILE (always
  NULL: no server file is readable, as under secure_file_priv). Still
  missing: XML functions (EXTRACTVALUE, UPDATEXML), JSON_SCHEMA_VALID,
  JSON_STORAGE_SIZE, WEIGHT_STRING, COERCIBILITY, STATEMENT_DIGEST*.
- **COMPRESS(), UNCOMPRESS() and UNCOMPRESSED_LENGTH()** are implemented
  in MySQL's format (four little-endian length bytes and a zlib stream),
  so compressed values move between MySQL and the engine. FreshRSS stores
  article bodies with COMPRESS(): every new article failed with "unknown
  function". The compressed bytes can differ from MySQL's (another zlib
  implementation); both servers decode either.
- **osTicket installs** (found installing it against the server):
  - The MySQL protocol's OK packet carries the insert id MySQL sends:
    the first generated AUTO_INCREMENT value, else the last one the
    statement wrote explicitly (`INSERT INTO t SET id = 5` -> 5), or the
    updated row's for ON DUPLICATE KEY UPDATE (`Result.OKInsertID`).
    mysqli's insert_id and PDO's lastInsertId() read it; it was 0 for
    explicit ids, so osTicket stored 0 as its forms' field references.
    `LAST_INSERT_ID()` still reports generated values only.
  - A column of a composite primary key left out of an INSERT is MySQL's
    1364 in strict mode and gets its implicit default without it (it
    failed with 1048 "cannot be null" in both).
  - `CREATE TABLE t (PRIMARY KEY (...), KEY ...) [table options] AS
    SELECT ...` keeps its keys and table options (they were dropped when
    no column was declared), and a text column keeps the collation the
    query gives it when that differs from the new table's, as MySQL does.
- **Kanboard's migrations run** (found installing Kanboard against the
  server):
  - `ALTER TABLE ... MODIFY|CHANGE col ... UNIQUE` adds a unique key even
    when the column has one (named `col_2`, ...), as MySQL does; a later
    `DROP INDEX col_2` failed with "index not found".
  - `ALTER TABLE ... CONVERT TO CHARACTER SET cs [COLLATE c]` sets the
    table default and every text column's collation and rebuilds the
    indexes; TEXT types grow when the character set needs more bytes per
    character (utf8mb3 TEXT becomes MEDIUMTEXT in utf8mb4). It was
    ignored.
  - The implicit index of a foreign key named `t_ibfk_N` by the statement
    takes the constraint's name; only engine-generated names give the
    index the column's name (`ForeignKeyDef.NameGenerated`).
  - `UNIQUE KEY` as a column attribute and `FOREIGN KEY index_name (...)`
    parse, and SHOW CREATE TABLE lists foreign keys by name.
- **ON DUPLICATE KEY UPDATE counts unchanged rows as MySQL does.** A row
  the update leaves as it was counts 0 affected rows for clients without
  CLIENT_FOUND_ROWS (the mysql client, mysqli, ROW_COUNT()) and 1 with it;
  it counted 2, as for a changed row, so applications read a no-op as an
  update.
- **Date columns compared with numbers.** A number compared with a DATE,
  DATETIME or TIMESTAMP column (`=`, `<`, ..., BETWEEN, IN, index lookups)
  is read as the date it names, as MySQL does: `d = 20240131` matches
  '2024-01-31' and `dt >= 20240101` midnight of that day. A number that
  names no date compares with the column's number (YYYYMMDD...), and an
  IN list converts its numbers only when all of them are dates.
- **ROUND of a string is a DOUBLE** (`ROUND('2.5')` is 2, half to even;
  `ROUND('abc')` is 0), and **BETWEEN compares under one type**: when an
  operand is a number, string operands are read as their leading numbers
  (`'' BETWEEN 'abc' AND 1e3` is true), as MySQL does.
- **JSON extractions in GROUP_CONCAT, MIN and MAX.** `GROUP_CONCAT`
  concatenates `j->'$.k'` as JSON text (`"v",1`), and `MIN`/`MAX` of a
  JSON extraction are typed JSON, so clients receive `"v"` as MySQL
  sends it.
- **String functions read JSON extractions as JSON text.** `LENGTH`,
  `CONCAT`, `UPPER`, `TRIM`, `SUBSTRING`, `REPLACE` and the other string
  functions read `j->'$.k'` and `JSON_EXTRACT(...)` as MySQL does, as the
  value's JSON text: a JSON string keeps its quotes (`CONCAT(j->'$.k')` is
  `"v"`, `LENGTH` 3), booleans are `true`/`false`, objects and arrays are
  written canonically. Use `->>` or `JSON_UNQUOTE` for the unquoted string.
- **ROUND, FLOOR and CEIL of integers are exact.** They computed through
  float64, so `ROUND(9223372036854775807)` was -9223372036854775808;
  integer arguments now stay integers (`ROUND(n, -d)` rounds half away
  from zero in integer arithmetic).
- **Aggregates without FROM run over one row.** A FROM-less SELECT with
  an aggregate accepted only bare aggregate calls (`SELECT 'x', COUNT(*)`
  failed with "aggregate functions required in this context", COUNT(NULL)
  was 1 and SUM returned a float); such queries, and FROM-less window
  functions and HAVING, now run over a one-row derived table as MySQL's
  DUAL does, so constant items, expressions over aggregates and HAVING
  work and COUNT returns an integer.
- **Expressions next to a window over a derived table.** Constant and
  expression items beside a window function over a derived table or CTE
  (`SELECT z + 1, 'k', ROW_NUMBER() OVER () FROM (...) d`) were NULL.
- **Numeric functions read hex literals as numbers** (`SQRT(0x10)` is 4,
  `ROUND(0x41)` 65; SQRT failed), and UNION and DISTINCT treat TRUE as 1,
  so `SELECT 1 UNION SELECT TRUE` is one row.
- **Hex literals are numbers in IS TRUE, BETWEEN and IN.** A hex or bit
  literal (`0x41`, `x'41'`, `b'1'`) is read as its number by IS TRUE / IS
  FALSE, by BETWEEN when another operand is a number and by IN lists next
  to numbers, as in MySQL: `0x41 IS TRUE`, `0x41 BETWEEN 1 AND 100` and
  `0x41 IN (65)` are true (they were false).
- **Expression columns after a star in joins read the right item.** The
  join projection evaluated an expression column as the select list's
  i-th item, but i counts the star-expanded columns: `SELECT t.*, x + 1
  AS e, 10, 20, 30 FROM t JOIN u ...` returned 30 as e and shifted the
  following columns, silently. Moodle's capability checks (`SELECT rc.*,
  CASE WHEN EXISTS(...) END AS entryexists, x.id AS ctxid, ...`) read a
  context column as their flag. Result columns are evaluated from their
  own expression (`selectItemExpr`), as the grouped path already did; the
  single-table, aggregate and empty-input paths use the same helper.
  Replaying Moodle's 8,777 logged SELECTs on identical data now gives
  MySQL's results for every one.
- information_schema columns take MySQL's collations: schema and table
  names, types, defaults and other texts compare and sort byte-wise
  (MySQL's utf8mb3_bin; Metabase's table list put DATABASECHANGELOG after
  lower-case names), column, index and constraint names fold.
  Joined information_schema tables name their result columns as defined
  (`c.update_rule` is UPDATE_RULE, as in MySQL); they were named as
  written. Table names in information_schema now match case-sensitively
  (`TABLE_NAME = 'fc'` does not find table FC), as MySQL on Linux.

- **information_schema.PROCESSLIST.** It did not exist (Friendica reads
  its own running queries from it). It lists the connections the session
  may see, as SHOW PROCESSLIST does (admins every one, others their own),
  with the running statement and the connection's database; SHOW
  PROCESSLIST reports the database too. The rows come from the server
  per session (`Session.SetProcessList`, bound with the schema view).
- An empty VARBINARY default reads '' in COLUMN_DEFAULT, as in MySQL (a
  BINARY(n) one is its zero padding, `0x`).

- **Self-joins with one aliased copy read the right copy.** In `FROM c x
  JOIN c ON c.k = x.k`, `c.col` names the unaliased copy, as in MySQL. A
  plain select column, a GROUP BY column and an aggregate argument
  resolved `c` by the table's name to the aliased first copy, and a WHERE
  condition on `c` narrowed the aliased main table through its index
  (`unqualifyIndexExpr`): wrong rows, silently. Friendica's
  account-user-view (`contact ucontact JOIN contact`) gave each user's own
  contact as their public one. Qualified names now go through
  `qualifierNames` (an aliased table is named by its alias only, its own
  name only when no table is named so strictly).
- **Quoted table and column names may hold any character MySQL allows**
  (`arrived-activity`, Friendica): 1-64 characters without control
  characters; table names exclude '/', '\\', '.' and ':' (':' separates
  partition tree names). They were limited to letters, digits, `_` and `$`.

- **Trigger metadata as MySQL reports it.** information_schema.TRIGGERS
  and SHOW TRIGGERS gave CREATED 1970-01-01, ACTION_ORDER as a position
  among all triggers, an empty SQL_MODE and utf8mb4_bin collations.
  Triggers keep their creation time (persisted with the definition,
  shown with MySQL's two fractional digits), ACTION_ORDER counts a table's
  triggers of one timing and event in creation order, SQL_MODE is the
  server default and the collations are the database's. Routines report
  the same SQL_MODE, and SHOW CREATE TRIGGER fills sql_mode and Created.

- **Stored routine metadata as MySQL reports it.** information_schema.
  ROUTINES has MySQL's 31 columns (return type details, DTD_IDENTIFIER,
  ROUTINE_BODY, EXTERNAL_LANGUAGE, IS_DETERMINISTIC and SQL_DATA_ACCESS
  from the routine's characteristics, ...), CREATED/LAST_ALTERED are the
  routine's creation time (persisted with it; they were 1970-01-01), the
  collations are the database's, and a function's ROUTINE_DEFINITION is
  its RETURN as written. SHOW FUNCTION/PROCEDURE STATUS has MySQL 8.4's
  Language column.

- **CREATE TABLE ... LIKE keeps expression defaults.** The copy is made
  from `DB.TableSchema`, which wrote `DEFAULT (NOW())` without its
  parentheses, so the new table showed `DEFAULT CURRENT_TIMESTAMP`.

- **DECIMAL scale through aggregates and more functions.** CONCAT, CAST
  AS CHAR and the other string contexts wrote MIN/MAX/SUM of a DECIMAL
  column without its scale (`CONCAT(MAX(price))` was '10', MySQL '10.00')
  and AVG without its four extra digits; ABS, unary minus, ROUND/TRUNCATE
  with a literal digit count and IFNULL/COALESCE did not keep a DECIMAL
  argument's scale either. An aggregate result substituted into its
  expression keeps its call (`query.NumberLiteral.Source`), and
  `decimalScaleOf` knows these functions.

- **Table sizes in TABLES / SHOW TABLE STATUS.** AVG_ROW_LENGTH,
  DATA_LENGTH, MAX_DATA_LENGTH, INDEX_LENGTH and DATA_FREE were NULL,
  which administration tools show as an unknown size. DATA_LENGTH and
  INDEX_LENGTH are now the size of the table's and its indexes' last
  flushed trees (`BTree.SerializedBytes`; at least 16384 per tree, as
  InnoDB reports an empty table), AVG_ROW_LENGTH their quotient by
  TABLE_ROWS, and ROW_FORMAT/CREATE_OPTIONS follow a declared ROW_FORMAT.

- **Stored NOT and unary minus keep their precedence.** Stored DEFAULT,
  CHECK and generated expressions are parsed again on open; NOT was
  written without parentheses, so `DEFAULT ((NOT (x > 1)) * 2)` read
  `NOT ((x > 1) * 2)` after a restart, and a minus of a negative number
  was written `--3`, which reads as a comment. They are written `(NOT x)`
  and `-(x)` now. Found by a fuzzer that compares stored expressions'
  values before and after a reopen.

- **utf8mb3 collations keep their names; PRIMARY KEY prefixes are
  kept.** utf8mb3_x (and the old utf8_x, MySQL 8's utf8mb3_x) collations
  were reported as utf8mb4_x. A dump of such a table declared utf8mb4
  columns, so a long key (Joomla's `varchar(1000)` primary key, 3000 bytes
  in utf8mb3) passed MySQL's 3072-byte key limit and the table did not
  load into MySQL. They are reported as declared (CHARACTER_SET_NAME,
  three bytes a character in CHARACTER_OCTET_LENGTH, `DEFAULT
  CHARSET=utf8mb3` without the default collation, as MySQL prints it);
  comparisons are unchanged. A table-level PRIMARY KEY's key part options
  (`PRIMARY KEY (id(100))`) are kept for SHOW CREATE TABLE
  (`TableDef.PrimaryKeyOptions`). Dumps of 30 applications now load into
  MySQL 8.4 with the same tables and data.

- **BLOB, BINARY and VARBINARY columns have no collation again.** Since
  their lengths are reported they were taken for text columns and given
  the table's default collation: SHOW CREATE TABLE wrote `blob COLLATE
  ...`, which MySQL refuses (a dump of Kimai, Metabase or Mautic lost those
  tables when loaded into MySQL), and under a `_ci` table default they
  compared case-insensitively. Tables saved with such a collation are
  repaired on open. Dumps of CobaltDB databases now load into MySQL 8.4
  with the same SHOW CREATE TABLE text and data.

- **DROP COLUMN takes its single-column CHECKs, as in MySQL.** A CHECK
  constraint reading only the dropped column is dropped with it (undone
  by ROLLBACK); one that also reads another column still refuses the
  drop (3959). Every such CHECK used to refuse it, which broke migrations
  dropping a constrained column. SHOW CREATE TABLE and information_schema
  list CHECK constraints by name, ignoring case, as MySQL does
  (`checksByName`). Renaming a column a CHECK reads is still allowed (the
  CHECK is rewritten), where MySQL refuses with 3959.

- **information_schema.PARTITIONS has MySQL's columns and rows.** Atlas
  reads PARTITION_DESCRIPTION (its inspection failed with "Unknown
  column"); the table had seven columns and no rows. It now lists one row
  per partition (method, `column` expression, RANGE bound) and a row of
  NULL partition columns for every other table, as MySQL does.
  GENERATION_EXPRESSION backslash-escapes quotes as MySQL does.
- **Prisma introspection (`prisma db pull`) works on every schema.** It
  panicked (`Option::unwrap()` on a `None` value) on any table with a BIT
  column: information_schema.COLUMNS had NULL NUMERIC_PRECISION for BIT
  and NULL lengths for BINARY, VARBINARY and BLOB columns. They now carry
  MySQL's values (bit width; byte lengths; BINARY and BIT without a width
  are binary(1)/bit(1)), and a BINARY default's COLUMN_DEFAULT drops its
  0x00 padding as MySQL's does. `prisma db pull` of 13 application schemas
  now prints the same models for CobaltDB and MySQL 8.4.

- **INTERVAL in stored expressions; expression defaults shown as MySQL.**
  `d + INTERVAL 1 DAY` as a generated column was refused ("unsupported
  expression": exprToSQL had no INTERVAL case) and `DEFAULT (NOW() +
  INTERVAL 2 HOUR)` could not be evaluated on INSERT. Both work. A
  DEFAULT written in parentheses is kept as an expression default
  (`ColumnDef.DefaultIsExpr`): SHOW CREATE TABLE writes `DEFAULT (now())`
  instead of `DEFAULT CURRENT_TIMESTAMP`, COLUMN_DEFAULT holds MySQL's
  canonical text, and CHECK constraints (SHOW CREATE TABLE, CHECK_CLAUSE)
  and GENERATION_EXPRESSION use the same canonical form.

- **Simple CASE in stored expressions.** `CASE a WHEN 1 THEN ...` in a
  generated column or CHECK was stored as `CASE a WHEN (a = 1) ...`, which
  reads `a = (a = 1)`: generated values took the ELSE branch for every
  value but the first, and such CHECKs were not enforced. It is stored as
  written now, and texts stored before are repaired on open
  (`repairStoredCaseTexts`); generated columns already filled keep their
  values until the row is updated.
- **Generated and functional-index expressions in MySQL's form.** SHOW
  CREATE TABLE writes them as MySQL 8.4 does (`mysqlCanonicalExpr`: lower
  case functions and keywords, every operation parenthesized,
  `_utf8mb4'...'` strings, `->>` as `json_unquote(json_extract(...))`),
  and generated columns as declared VIRTUAL (MySQL's default) or STORED
  (`ColumnDef.GeneratedKind`; all are stored by the engine). The schemas
  of 30 applications now give SHOW CREATE TABLE text identical to MySQL's.

- **`mysqldump --single-transaction` works in multi-database mode.** It
  starts its snapshot transaction before selecting the database, and USE
  refused to leave a database while a transaction was open. A transaction
  that has done nothing yet now moves with the connection (rolled back and
  begun again, WITH CONSISTENT SNAPSHOT kept); one with changes still
  cannot leave its database.

- **Stored string literals escape backslashes.** A DEFAULT, CHECK or
  generated expression is stored as SQL text and parsed again on open;
  `DEFAULT 'OCA\\Work\\File'` (Nextcloud) was stored unescaped and read
  `'OCAWorkFile'` after a restart. Texts stored before this keep their
  single backslashes.
- **SHOW CREATE TABLE round-trips application schemas.** Loading the
  schemas of 30 applications (mysqldump --no-data) into CobaltDB and into
  MySQL 8.4 gives the same SHOW CREATE TABLE text except generated and
  functional-index expressions: double(M,D)/float(M,D) defaults keep their
  scale (`'0.0000'`), a nullable TIMESTAMP with a default is written `NULL
  DEFAULT ...`, foreign key column lists are joined by ", " as MySQL does,
  and ROW_FORMAT is kept (`TableDef.RowFormat`, display only).

- **BINARY(n) values are padded with 0x00 bytes to n**, as in MySQL
  (defaults too; longer values fail with 1406, or are cut outside strict
  mode). OpenEMR finds rows without a uuid by `uuid = '<16 NUL bytes>'`;
  unpadded values never matched.
- **Column types as MySQL 8.4 prints them** (SHOW CREATE TABLE,
  information_schema): ENUM/SET values keep their case (`enum('Yes','No')`
  was printed `enum('yes','no')`), integer display widths are dropped
  except `tinyint(1)` (`int(11)` is `int`), `char` is `char(1)`, FLOAT/DOUBLE
  defaults are numbers (`'0.0'` is `'0'`), `ON UPDATE CURRENT_TIMESTAMP()`
  loses its parentheses, a BINARY(n) default shows its padding
  (`'\0\0\0\0'`), and BINARY/VARBINARY COLUMN_DEFAULT is hex (`0x6162`).

- **OpenEMR 7 installs and runs** (install data identical to MySQL's,
  255,128 rows; logged-in pages identical). Fixes found on the way:
  - `COMMIT;` (and other statements whose first word touches their `;`
    or follows a comment) was classified as an unknown statement and
    refused for non-admin users ("statement requires an administrator").
  - A subquery without FROM reads the outer row: `UPDATE t SET id =
    (SELECT MAX(id) + 1)` failed with "Unknown column 'id'". In a SELECT
    list such a subquery whose item aggregates outer columns aggregates the
    outer query, as in MySQL (`SELECT (SELECT MAX(id) + 1) FROM t` returns
    one row); `(SELECT COUNT(*))` stays the subquery's own.
  - A prepared `SET time_zone = ?` / `SET @v = ?` evaluated its value
    without the statement's parameters ("placeholder index out of range").
  - A raw NUL byte inside a string literal is part of it (PHP sends binary
    UUIDs unescaped); it ended the literal ("unterminated string literal").
    NUL bytes outside literals are still refused.
  - The column attribute `TEXT BINARY` / `CHAR(n) BINARY` is the
    utf8mb4_bin collation, as in MySQL; it was ignored, so under a
    case-insensitive table default `constant_name = 'Patient'` also matched
    'PATIENT' and 'patient'.
  - A join whose WHERE narrows the joined table with unqualified names only
    that table has (`... JOIN lang_constants ON ... WHERE lang_id = ? AND
    constant_name = ?`) finds the main table's rows through the joined
    table's index; it read the whole main table (0.45 s per translation
    lookup, minutes per page).

- **`mysql.user`.** Installers that check whether their account exists
  before CREATE USER (`SELECT user FROM mysql.user WHERE user = ? AND
  host = ?`, OpenEMR) failed with "Table 'cobaltdb.user' doesn't exist".
  `mysql.user` is now a read-only result of the server's accounts (Host
  '%', User, plugin, account_locked, password_expired), filled from the
  authenticator (`DB.SetAccountLister`, set by
  `MySQLServer.SetAuthenticator`; databases of multi-database mode list
  the same accounts). Reading it needs a privilege on it or a global grant,
  as in MySQL. Other `mysql.*` tables are still the database's own tables.

- **CREATE TABLE ... AS SELECT nullability; DECIMAL precision.** CTAS
  columns copied from NOT NULL columns are NOT NULL and COUNT is `bigint
  NOT NULL DEFAULT '0'`, as in MySQL (`ctasNullability`, from the result
  column origins); every CTAS column was nullable. DECIMAL expressions get
  MySQL's precision instead of 65 (`decimalPrecision`: SUM p+22, AVG p+4,
  MIN/MAX p, + and - the wider integer part plus the larger scale plus
  one, * the sum; SUM(DECIMAL(6,2)) is DECIMAL(28,2)), which CTAS columns
  and result metadata (JDBC getPrecision) show.

- **Case-insensitive ties.** MIN/MAX of a `_ci` column now return the first
  of the values that compare equal in key order, as MySQL does ('Apple'
  before 'apple'); the aggregate fast path's unordered scan returned any of
  them. ORDER BY 1 (or any ORDER BY expression held as a hidden column) on
  a collation-keeping expression of a `_ci` column sorts folded
  (`markHiddenOrderByFolds`); `LEFT(s, 2) ... ORDER BY 1` sorted byte-wise
  ('AP' before 'Ap') while the same expression under an alias folded.

- **Composite primary key lookups.** Equalities on the leading columns of a
  composite primary key read one row (all columns given) or a key range of
  the table (a prefix); both read the whole table before. Laravel's
  taggables pivot, PRIMARY KEY (tag_id, taggable_id, taggable_type): a
  join through `tag_id = ?` took 261 ms at 100,000 rows, 23 ms now
  (`compositePKKeys`).

- **Tenant-scoped queries use their indexes; ORDER BY is stable.** With an
  index (company_id, created_at):
  - a primary key equality or IN list wins over other conjuncts
    (`company_id = ? AND id IN (...)` read the tenant's rows: 78 ms ->
    0.02 ms at 50,000; `primaryKeyConjunct`);
  - `company_id = ? AND created_at >= ? AND created_at < ?` reads the index
    range under the prefix (85 ms -> 2 ms; `compositeRangeKeys`, text
    columns with string bounds, BETWEEN too);
  - `company_id = ? [AND status = ?] ORDER BY created_at [DESC] LIMIT n`
    walks the index range in order and stops at LIMIT (76 ms -> 0.5 ms;
    `compositeOrderedCandidates`, NULLs first ASC / last DESC as in MySQL).
  - ORDER BY sorted with an unstable sort, so tied rows came back in an
    arbitrary order; it is stable now (single-table, join and grouped
    paths), which also makes descending LIMIT ... OFFSET pages over ties
    follow MySQL's backward index scan.

- **Composite index prefix lookups.** Index selection served one equality,
  so `company_id = ? AND number = ?` read every row of the company through
  any index starting with company_id and filtered them, although UNIQUE
  (company_id, number) named the row: 57 ms per lookup at 50,000 invoices
  of one company (Invoice Ninja checks each new number this way), slower
  than a full scan. Equalities on two or more leading columns of a
  composite index now use the whole prefix (a point read for a fully
  covered unique index; `catalog_index_composite.go`), and `col IS NULL`
  counts as one for indexes that hold NULL rows (`company_id = ? AND
  deleted_at IS NULL`: 54 ms -> 1.4 ms). EXPLAIN reports the index.

- **Composite indexes hold rows with NULL values.** A non-unique composite
  index left out every row with a NULL in an indexed column, so it served
  a lookup on its leading columns only when the other columns were NOT
  NULL. Laravel's soft-delete keys end in a nullable `deleted_at`: Invoice
  Ninja's `documents (documentable_id, documentable_type, deleted_at)` key
  was never used and each lookup read the whole table (30 ms vs 0.4 ms on
  7,700 rows; 200 lookups now take 141 ms instead of 6.1 s). Such indexes
  now store NULL parts (`IndexDef.NullEntries`), new ones from creation and
  older ones after REINDEX, which a database opened from disk runs once for
  each table that has one (`Catalog.IndexesWithoutNullEntries`). Unique
  indexes still skip rows with a NULL, as MySQL's uniqueness does.

- **Aggregates inside CAST; derived table errors; grouped windows; zero
  dates.** Found with Leantime 3:
  - `CAST(SUM(hours) AS DECIMAL(10,2))` made no aggregate query (the
    aggregate collector did not descend into CAST, interval, JSON path or
    JSON_CONTAINS nodes), failing with "unknown function: SUM"; ORDER BY
    and HAVING with `CAST(SUM(x) ...)` and correlated subqueries with
    `CAST(outer.col ...)` resolve through CAST too.
  - A derived table that failed inside a JOIN reported a bare "table not
    found" (`resolveJoinTable` swallowed its error); it now reports
    "error in derived table 'a': ..."; a joined view likewise reports
    its own error ("error in view 'v': ...").
  - Grouped columns a window function reads but the SELECT list leaves out
    are hidden group columns (`addHiddenWindowGroupColumns`): `SUM(h) OVER
    (ORDER BY id) ... GROUP BY t, h, id` gave every row the partition
    total, and a window inside an expression of a grouped query was NULL.
  - Zero dates ('0000-00-00 00:00:00'): YEAR/MONTH/DAY are 0, DATE() is
    '0000-00-00', DATE_FORMAT writes numeric specifiers and is NULL for
    calendar ones, UNIX_TIMESTAMP is 0 (`catalog_zero_date.go`); all were
    NULL. A DATE/DATETIME/TIMESTAMP/TIME column in arithmetic is its number
    (`d + 0` is 20240305101112, `query.TemporalNumberEvaluator`); it failed
    with "cannot add non-numeric values".

- **Reserved words qualify names before a period.** MySQL reads a word
  right before `.` as a qualifier even when it is reserved: EspoCRM writes
  `case.id` and `call.id` for its `case` and `call` tables, which failed
  with "expected END, got id". The lexer now returns such a word as an
  identifier (`case .id`, with a space, stays an error, as in MySQL).

- **Set operations ordered by expressions.** `(...) UNION (...) ORDER BY
  <expression>` (Flarum's discussion list orders by `is_sticky AND NOT
  EXISTS (SELECT ... WHERE s.discussion_id = id) DESC`) failed with "ORDER
  BY of a set operation must name a result column or position", at top
  level, in derived tables, IN subqueries and CTEs. The parser now wraps
  such a set operation as `SELECT * FROM (set operation) AS __derived_n
  ORDER BY ... LIMIT ...` (`orderSetOpByExpressions`), whose outer query
  evaluates expressions and correlated subqueries over the result rows.
  A prepared parenthesized query that fails reports its own error
  (`isReadStatement` skips leading parentheses) instead of "unsupported
  statement type: *query.UnionStmt".

- **ROUND follows the value's kind.** ROUND of a DOUBLE value (a literal
  with an exponent, a FLOAT/DOUBLE/REAL column, SQRT/POW/trigonometric
  results) rounds half to even, as MySQL's rint does (`ROUND(2.5e0)` is 2,
  `ROUND(0.125e0, 2)` is 0.12); exact values keep rounding half away from
  zero (`ROUND(2.5)` is 3). `query.roundApproximate`,
  `EvalContext.ColumnIsApproximate`. An integer rounded to tens stays an
  integer (`ROUND(-2, -1)` was -0), and integer division is DECIMAL text
  with scale 4 in string functions (`CONCAT(10/4)` is '2.5000').

- **YEAR columns.** They are sent as MYSQL_TYPE_YEAR (unsigned, zerofill)
  and zero-filled to four digits in text results (YEAR 0 is `0000`), and
  the strings `'0'` and `'00'` store 2000, as in MySQL; they were plain
  integers printed as `0` and both strings stored 0. MIN/MAX of a YEAR
  column stay plain numbers.

- **latin1 client connections are converted.** A MySQL client that
  connects with a latin1 collation or runs `SET NAMES latin1` /
  `SET CHARACTER SET latin1` / `SET character_set_client|results = latin1`
  (the mysql CLI in a container without a locale, older PHP applications)
  sent latin1 bytes that were stored as they came, invalid UTF-8 every
  other client read as garbage, and got UTF-8 back. Statement text, string
  parameters of prepared statements, result text, column names and error
  messages are now converted between latin1 (MySQL's, i.e. Windows-1252)
  and the stored UTF-8, and characters latin1 lacks are sent as `?`, as
  MySQL does (`pkg/protocol/mysql_charset.go`, `Session.ClientCharset` /
  `ResultsCharset`). `@@character_set_client`, `_results`, `_connection`
  and `@@collation_connection` report the session's values.

- **AUTO_INCREMENT columns outside the primary key are numbered.** A table
  keyed by another column (SuiteCRM's `cases`: char(36) `id` primary key,
  `case_number int NOT NULL AUTO_INCREMENT` with a UNIQUE key) stored 0 (or
  NULL) in the column for every row, so the second row failed with a
  duplicate key. The column now takes the table's counter like a composite
  key's AUTO_INCREMENT column (`nonKeyAutoIncrement`), explicit values raise
  it, primary key values no longer do, and crash recovery raises it past
  the column's replayed values.

- **CREATE VIEW checks its tables.** A view over a missing table fails with
  1146 when it is created, as in MySQL (`DB.viewMissingTable`); it was
  stored and every SELECT of it failed. Errors of SHOW [FULL] COLUMNS,
  DESCRIBE, SHOW INDEX, SHOW CREATE TABLE, ALTER TABLE, CREATE INDEX,
  RENAME TABLE and LOCK TABLES on a missing table name it ("Table 'db.t'
  doesn't exist"; `DB.nameMissingObject`, now on the query path too), and
  DROP TABLE's 1051 reads "Unknown table 'db.t'". LimeSurvey probes its
  settings table with SHOW FULL COLUMNS.

- **BIGINT UNSIGNED values in expressions.** `CAST(-5 AS UNSIGNED)` is
  18446744073709551611 (it returned -5), `CAST(18446744073709551615 AS
  SIGNED)` is -1, integer literals from 2^63 to 2^64-1 evaluate to uint64
  instead of an inexact float, and `+ - *` and comparisons with a value past
  BIGINT are exact (`catalog_unsigned_arith.go`: `unsignedArithmetic`,
  `compareUnsigned`); a result outside 0..2^64-1 is error 1690. Not yet
  covered: a small unsigned value going negative (`CAST(3 AS UNSIGNED) - 5`
  is -2, MySQL's 1690) and storing values past 2^63 in a BIGINT UNSIGNED
  column (1264).

- **DOUBLE values of 1e15 and more convert to text in MySQL's exponent
  form.** Results, `CONCAT`, `CAST AS CHAR`, JSON values and string keys
  wrote every digit (`100000000000000000000`); MySQL writes the shortest
  digits that read back the same double in scientific notation from 1e15
  up (`1e20`, `1.8446744073709552e19`), and JSON doubles below that with
  `.0` (`[100.0]`). `query.MySQLDoubleText`/`MySQLJSONDoubleText` are
  shared by the protocol, `ValueToStringKey`, the JSON writer and stored
  JSON normalization. An integer literal past BIGINT is a DECIMAL in MySQL
  and keeps its digits (`query.BigIntegerLiteral`: a DECIMAL(n,0) result
  hint, DECIMAL text in string functions, digits in JSON_ARRAY/OBJECT).

- **Correlated EXISTS runs as a semi-join.** `WHERE EXISTS (SELECT ...
  FROM s WHERE s.id = t.s_id AND <conditions on s>)` ran the subquery once
  per outer row (Snipe-IT's ready-to-deploy asset scope: 59 ms over 2,600
  rows, MySQL 8 ms). When the only correlation is one equality between
  numeric columns, a SELECT now runs the rest of the subquery once and
  looks each outer value up in its result (12 ms). Results are unchanged.
- `information_schema.COLUMNS` and `STATISTICS` list a table's rows by
  column or index name (ignoring case) when the query has no ORDER BY, as
  MySQL 8 does (it reads them through the data dictionary's name keys);
  they were in position order. Queries that need positions must ORDER BY
  ORDINAL_POSITION / SEQ_IN_INDEX, as on MySQL; SHOW COLUMNS and DESCRIBE
  still list columns by position. Directus showed fields in this order.

- A server started with `-default-collation` (`[storage]
  default_collation`) reports that collation as the database's default:
  `@@collation_database`, `@@collation_server`, `@@collation_connection`,
  `information_schema.SCHEMATA.DEFAULT_COLLATION_NAME` and SHOW CREATE
  DATABASE (`Catalog.DatabaseCollation`). They said `utf8mb4_bin`, and
  Directus warned at every start that none of its tables
  (`utf8mb4_0900_ai_ci`) matched the database's default collation.

- SHOW DATABASES and `information_schema.SCHEMATA` list every name the
  database has been given (CREATE DATABASE, USE, the handshake), not only
  the session's. An information_schema query with `<x>_SCHEMA = 'name'`
  (TABLE_SCHEMA, CONSTRAINT_SCHEMA, ...) for one of those names reports its
  rows under that name. Zabbix's container checked `SCHEMATA` and
  `information_schema.tables WHERE table_schema = 'zabbix'` from a session
  without a database, found nothing, and loaded its schema again on every
  start ("table already exists").

- SHOW CREATE TABLE writes column collations as MySQL 8 does: `CHARACTER
  SET cs COLLATE c` for a collation the column declared
  (`ColumnDef.ExplicitCollation`), and `COLLATE c` for an inherited one
  that is not its character set's default, so every text column of a
  `utf8mb4_unicode_ci` table lists it. Inherited `utf8mb4_bin`, the
  engine's default, is still left to the table line.

- **Matomo installs, tracks and archives** like on MySQL 8.4 (the same
  hits give the same visits, numeric archives and report blobs apart
  from timing-dependent values): prepared `SHOW ... LIKE ?` / `WHERE ...
  = ?` and `SHOW INDEX ... WHERE Key_name = ?` bind their parameters (they
  failed with "placeholder index out of range"); an ORDER BY name two
  joined tables share resolves to the selected column (MySQL's select
  list first; it was "ambiguous"); `SUM(IFNULL(int, 0)) / 1000` is DECIMAL
  with scale 4 and SUM over a derived table's COUNT column is DECIMAL, as
  in MySQL.

- **The server reports MySQL 8.4** (`8.4.6-CobaltDB`, VERSION(),
  @@version and the handshake; was 8.0.36): the engine follows MySQL 8.4,
  the LTS its behavior is compared with, and Moodle 5 refuses an older
  server.
- **SHOW VARIABLES and performance_schema/information_schema
  `*_VARIABLES` write switches as ON/OFF**, as MySQL does (`@@x` stays
  1/0); Moodle requires `innodb_file_per_table` to read ON.
- **Moodle installs** (487 tables; identical to an install on MySQL 8.4
  apart from random keys): `CONSTRAINT PRIMARY KEY (id)` (a CONSTRAINT
  without a symbol) parses in CREATE TABLE.

- **Firefly III's migrations give MySQL's schema** (apart from an index
  on a TEXT column MySQL refuses and CobaltDB keeps): table and column
  names may start with a digit or contain `$` (`2fa_tokens`); the first
  column of a composite UNIQUE key reports COLUMN_KEY MUL, as in MySQL
  (UNI is for single-column unique keys); a quoted DECIMAL default
  (`DEFAULT '0'`) reads with the column's scale in information_schema and
  SHOW CREATE TABLE.

- **Rows a transaction inserted come back in key order.** Inside a
  transaction an unordered SELECT (plain, derived, joined) returned the
  transaction's own new rows in map order (4,1,2,3) instead of primary
  key order, as InnoDB returns them; applications iterate such results
  without ORDER BY (Redmine's default data built its workflows in another
  order than on MySQL). Verified by installing Joomla, Nextcloud, Gitea
  and Redmine on CobaltDB and on MySQL 8.4 and comparing every table.

- **BookStack's Laravel migrations give MySQL's schema** (compared column
  by column and key by key with the same migrations on MySQL 8.4):
  ALTER TABLE ... DROP of a primary key column takes it out of the key
  first, as MySQL does (a single-column key is dropped, a composite key
  keeps its other columns, collisions are 1062); it failed with "cannot
  drop PRIMARY KEY column". A literal DEFAULT of a TEXT/BLOB column from a
  non-strict session is ignored, as in MySQL, and SHOW CREATE TABLE writes
  TEXT/BLOB/JSON defaults as `DEFAULT (expr)` (a dump with `longtext
  DEFAULT ''` did not load into MySQL) and a nullable TEXT without
  `DEFAULT NULL`. Without a primary key, the first UNIQUE key whose
  columns are NOT NULL reports its columns as PRI in information_schema,
  as InnoDB's implicit key does.
- **DROP DATABASE works after a restart.** The names clients used for the
  database are kept in the catalog; `DROP DATABASE IF EXISTS app; CREATE
  DATABASE app` after a restart dropped nothing, and the next CREATE TABLE
  failed with "table already exists".

- **Index names are per table, as in MySQL.** An index whose name another
  table already uses keeps that name within its table (`IndexDef.KeyName`;
  the catalog stores it as `<table>_<name>`), and SHOW CREATE TABLE, SHOW
  INDEX, information_schema, duplicate key errors and DROP/RENAME/ALTER
  INDEX ... ON table use it. Unnamed keys are named after their first
  column (then `col_2`, `col_3`, in definition order) instead of
  `<table>_<cols>_idx` / `<table>_uniq_<n>`, which made mysqldump output
  unloadable in MySQL (names over 64 characters). A second key of the same
  name in one table is MySQL's 1061; CREATE INDEX of a name another table
  uses no longer fails. Indexes created before keep their stored names.
  Duplicate key errors name the first violated key in MySQL's key order.
- **information_schema sorts names case-insensitively** even when no table
  has a case-insensitive collation (`ORDER BY INDEX_NAME` put PRIMARY
  before lower-case names).
- **Result columns.** A qualified column of a grouped query over a derived
  table is named after the column (it was `col0`); in a grouped join an
  alias naming another table's column no longer reads that column; an
  IF/CASE whose branches are DECIMALs of one scale prints that scale.

- **sql_mode without strict mode is honored.** A session that sets
  sql_mode without STRICT_TRANS_TABLES/STRICT_ALL_TABLES/TRADITIONAL
  (PrestaShop and WordPress run `SET sql_mode = ''`), and INSERT/UPDATE
  IGNORE in any mode, now write as MySQL does: a NOT NULL column without a
  default that an INSERT leaves out gets the implicit default (0, '', a
  zero date) instead of error 1364; a non-numeric string for a number
  column is its leading number ('' is 0); out-of-range numbers are
  clipped, long strings cut, impossible dates stored as the zero date,
  values outside an ENUM as ''; NULL written to a NOT NULL column by
  UPDATE, multi-row INSERT or INSERT ... SELECT is the implicit default (a
  single-row INSERT still fails with 1048); division by zero in data
  changes is NULL. '' or 'abc' for an AUTO_INCREMENT column (non-strict)
  and '0' (any mode) generate the next id. Sessions are strict until they
  set sql_mode, as before (`catalog.BindLenientWrites`,
  `catalog_sql_mode.go`).
- **GROUP BY names in joins resolve through the select list.**
  `SELECT ag.id ... FROM a JOIN ag ... GROUP BY id` groups by `ag.id`, as
  MySQL does, instead of failing with "ambiguous column name"
  (PrestaShop's product page). Ambiguous columns are MySQL's error 1052;
  1366 messages use MySQL's wording.

- **MediaWiki installs and runs.** A quoted table or column name that is
  a keyword (`` CREATE TABLE `text` ``, `` `json` ``, `` `select` ``) was
  refused by a catalog-level reserved word list; reserved words are now
  the parser's concern only (it refuses them unquoted, as MySQL does).
  `FROM a STRAIGHT_JOIN b ON ...` took STRAIGHT_JOIN as a's alias (an
  implicit alias is never an unquoted reserved word now). Named lock
  functions inside an expression (`SELECT IF(GET_LOCK('k', 1), ...,
  NULL)`) are evaluated; they worked only as top-level select items.

- **DDL commits the open transaction in MySQL sessions.** As in MySQL,
  CREATE/ALTER/DROP (tables, indexes, views, routines, triggers, events,
  databases), RENAME and TRUNCATE TABLE, LOCK TABLES and the table
  maintenance statements commit an open transaction first and run outside
  it. They joined the transaction, so a ROLLBACK undid the DDL and the
  writes before it, and the protocol kept reporting a transaction clients
  knew had ended: PHP's PDO then refused the next `beginTransaction()`
  ("There is already an active transaction"), failing Drupal's install.
  Temporary tables are exempt and are not undone by ROLLBACK (the undo
  failed). The embedded API keeps transactional DDL.

- **UPDATE ... JOIN of derived tables and CTEs; more server variables.**
  SET could not read the columns of a derived table or CTE joined to an
  UPDATE ("Unknown column"): Joomla publishes nested-set nodes with
  `UPDATE t INNER JOIN (SELECT ... AS newPublished ... GROUP BY ...) AS c2
  SET state = c2.newPublished`. SHOW VARIABLES / `@@` now report MySQL
  8.4's defaults for max_heap_table_size, tmp_table_size, the buffer
  sizes, innodb_file_per_table, innodb_default_row_format,
  sql_require_primary_key and a few more applications read (Joomla's
  Smart Search failed on a missing row).

- **Mattermost runs.** Statement shapes from Mattermost 9.11 that failed:
  `ALTER TABLE t ADD CONSTRAINT UNIQUE KEY name (...)` (no symbol; the key
  takes the index name, else the symbol, else the first column); a
  multi-statement migration opening with a comment before CREATE PROCEDURE
  was split inside the body; `SELECT @v := ...` inside a stored program
  body (bodies with `:=` now bind user variables to the caller's session
  when they run); `CREATE INDEX ... ALGORITHM=... LOCK=...`, `CREATE INDEX
  i USING BTREE ON ...` and `DROP INDEX ... LOCK=...`; `DELETE FROM alias
  USING t AS alias JOIN ...`; `UPDATE IGNORE` and `DELETE IGNORE` (rows
  failing a duplicate key or foreign key are skipped: single-table
  statements on keyed tables run row by row); an aggregate inside an
  expression (`COALESCE(MAX(id), 0)`) returned a float, which drivers
  refuse to scan into integers; a prepared statement with `LIMIT ?` in a
  derived table failed at PREPARE.

- **SAVEPOINT in MySQL sessions; ALTER TABLE db.a RENAME db.b.** With
  autocommit off a session is always in a transaction, so SAVEPOINT
  begins one (JDBC sets a savepoint right after `setAutoCommit(false)`);
  with autocommit on and no transaction it is accepted and does nothing,
  as in MySQL. Both failed with "SAVEPOINT can only be used within a
  transaction". ROLLBACK TO / RELEASE of an unknown savepoint is MySQL's
  1305 (`SAVEPOINT x does not exist`). `ALTER TABLE db.a RENAME [AS]
  db.b` (Liquibase writes it) failed to parse.

- **Negated strings are doubles; WHERE on a JSON column.** `-s` of a
  string is a DOUBLE, as MySQL reads a string in a number context
  (`-'abc'` is `-0`, `-'3x'` is `-3`); it was an integer. A JSON column
  used as a whole WHERE is true unless its value is the number 0 (JSON
  `false` is true), as in MySQL.

- **JSON columns store MySQL's canonical form.** A value written to a
  JSON column is normalized as MySQL normalizes it: object keys ordered
  by length then bytes, the last of duplicate keys kept, `", "`/`": "`
  separators, escapes decoded, numbers normalized (`1e2` is `100.0`,
  `1.50` is `1.5`, `-0` is `0`). The text was kept as written, so equal
  documents written differently grouped and compared apart and came back
  as written (also through the embedded API). A JSON column is a JSON
  value under NOT/AND/OR and next to another JSON operand
  (`j = CAST('{...}' AS JSON)`), `WHERE 0x41` reads the literal's number,
  and BETWEEN's upper bound is a predicate (`x BETWEEN a AND b IN (...)`
  is `x BETWEEN a AND (b IN (...))`).

- **JSON values compare and sort as JSON.** A comparison or IN list with
  a JSON operand (`col->'$.k'`, JSON_EXTRACT, JSON-returning functions,
  `CAST(... AS JSON)`) converts the other operand to JSON and orders
  different JSON types as MySQL does (BOOLEAN > ARRAY > OBJECT > STRING >
  numbers > null): JSON `true = 1` is false, `"v" > 0` is true, `1 = '1'`
  is false and `true = TRUE` is true; they compared the Go values. Such a
  value used as a condition (WHERE, AND, OR, NOT, IS TRUE) is true unless
  it is the number 0, and ORDER BY of one uses the JSON order. A plain JSON
  column reference and MIN/MAX are compared as before.

- **JSON extraction results match MySQL's text.** Over the MySQL
  protocol a JSON string extracted with `->` or JSON_EXTRACT is sent
  quoted even when it reads as JSON (`"10"`, `"[1]"`, `"null"`; they came
  as the number 10, an array, null), a column holding a JSON null keeps its
  JSON type (its strings came unquoted), and UNION keeps a type both sides
  declare. JSON_EXTRACT with several paths returns an array of the values
  found (it returned the first). `->>` and `JSON_UNQUOTE(JSON_EXTRACT())`
  of a non-string give its JSON text (`true`, `{"x": "1"}`; they gave 1,
  NULL or Go text). The embedded API still returns extracted strings
  unquoted.

- **Predicate precedence and hex literals in conditions follow MySQL.**
  IN, BETWEEN, LIKE, REGEXP and MEMBER OF bind tighter than the
  comparison operators, so `a = b IN (0)` is `a = (b IN (0))`; it was
  parsed as `(a = b) IN (0)` and selected other rows. A hex or bit
  literal used as a condition (`CASE WHEN 0x41`, `IF(0x00, ...)`,
  `NOT b'1'`, AND/OR/XOR operands) is its number, not its text.

- **SUM/AVG of ENUM and SET columns; GREATEST/LEAST follow the
  collation.** SUM, AVG, STD and VARIANCE (grouped, joined, windowed)
  read an ENUM value as its position and a SET value as its bit mask, as
  MySQL does; they read the text and returned 0. GREATEST and LEAST of
  strings compare case-insensitively under a `_ci` column or default
  collation (`LEAST('a', 'B')` is 'a') and return the argument as given;
  they compared bytes.

- **Division by zero follows MySQL.** `x / 0`, `x % 0`, `MOD(x, 0)` and
  `x DIV 0` now return NULL in queries (SELECT, SET, views, CTEs) instead
  of failing the statement, and fail with MySQL error 1365 (SQLSTATE
  22012, "Division by 0") in data changes - INSERT, UPDATE, DELETE
  (including their WHERE), LOAD DATA and CREATE/ALTER TABLE defaults -
  except INSERT IGNORE and LOAD DATA IGNORE/LOCAL, which store NULL, as
  MySQL's default strict mode with ERROR_FOR_DIVISION_BY_ZERO does.
  `MOD(x, 0)` and `x % 0` were inconsistent before (NULL vs. error).

- **Session time zones; NOW() follows time_zone (UTC by default).**
  `SET time_zone` was accepted and ignored (`@@time_zone` stayed SYSTEM),
  and NOW()/CURRENT_TIMESTAMP/CURDATE()/CURTIME() read the host's local
  time while UNIX_TIMESTAMP, FROM_UNIXTIME and the reported
  system_time_zone were UTC, so on a host outside UTC the two disagreed
  and frameworks that set the session zone (Laravel sends `SET
  time_zone='+00:00'`) stored shifted timestamps. Now `SET time_zone =
  '+03:00' | 'Europe/Istanbul' | 'SYSTEM'` is validated (1298) and gives
  the session's NOW(), CURRENT_TIMESTAMP defaults, SYSDATE(),
  UNIX_TIMESTAMP(datetime) and FROM_UNIXTIME its zone; NOW() is the
  statement's start time. SYSTEM is UTC unless `Options.DefaultTimeZone`
  (server `-default-time-zone`, `[storage] default_time_zone`) says
  otherwise: **on a host outside UTC, NOW() now returns UTC by default**
  (set `-default-time-zone` to the local zone for the previous behavior).
  TIMESTAMP columns are not converted between zones.

- **CALL returns no result set for OUT parameters over the MySQL
  protocol**, as in MySQL; clients read them through the `@variable` given
  for them. The embedded API (no session) still returns them as one row.
- **Procedure parameters accept sized types** (`OUT g VARCHAR(10)`, `INT
  UNSIGNED`); the size failed to parse.

- **Temporary tables belong to their session**, as in MySQL. They were
  ordinary catalog tables shared by every connection and kept until
  restart, so a second connection's `CREATE TEMPORARY TABLE t` failed, a
  temporary table could not take the name of a permanent one, and other
  connections saw it. A session's temporary table now shadows a permanent
  table of its name in that session only, other sessions may have their
  own, and it is dropped when the connection ends or is reset. SHOW TABLES
  and information_schema.TABLES list no temporary table. Without a session
  (the embedded API) a temporary table is still one catalog table that is
  not persisted.

- **Aggregates of CASE/IF keep DECIMAL scale.** `SUM(CASE WHEN ... THEN
  amt ELSE 0 END)` over a DECIMAL(10,2) column is sent with two decimals
  (400.00) as by MySQL; it was sent as 400. The widest branch decides,
  NULL branches aside (`aggregateArgScale`).

- **SET columns in number contexts are bit masks**, as in MySQL: member k
  is bit k-1, so `s + 0`, `s & 2`, `s = 5` and `s > 3` read 'x,z' of
  SET('x','y','z') as 5 (they read it as text, 0), and a number written
  to a SET column names members by its bits (5 stores 'x,z'; a number with
  bits past the members fails with 1265).

- **REGEXP follows the collation of its arguments.** On a
  case-insensitive column (or literals under a `_ci` default collation)
  `s REGEXP '^ap'`, REGEXP_LIKE, REGEXP_INSTR, REGEXP_SUBSTR and
  REGEXP_REPLACE ignore case, as in MySQL; they always matched
  case-sensitively, so such filters silently missed rows. A `utf8mb4_bin`
  operand, `COLLATE utf8mb4_bin` or match_type 'c' keeps it case-sensitive.

- **DATE, DATETIME and TIMESTAMP columns check and normalize their
  values, as MySQL's strict mode does.** They stored any value as given:
  '2024-02-30', '2024-01-01 25:00:00', 'abc' and the number 20240315 sat
  in DATE/DATETIME columns, and '2024/03/15' or '24-3-5' were kept in that
  form. Values are now read in MySQL's forms (any punctuation between
  parts, two-digit years, 'T', digit strings and numbers such as YYYYMMDD
  and YYYYMMDDhhmmss) and stored canonically ('YYYY-MM-DD', 'YYYY-MM-DD
  hh:mm:ss[.f]'); a date-time written to a DATE keeps its date. Impossible
  values, other text and TIMESTAMPs outside 1970-01-01 00:00:01 ..
  2038-01-19 03:14:07 fail with MySQL's 1292 ("Incorrect date value: 'v'
  for column 'c' at row 1"). Zero dates ('0000-00-00') are still accepted
  (MySQL refuses them by default but loads dumps holding them with a
  relaxed sql_mode). Rows written before keep their values.
- **YEAR columns map two-digit years** (24 is 2024, 99 is 1999) and refuse
  values outside 1901-2155 (1264); **VARCHAR(n) cuts trailing spaces past
  n** instead of failing with 1406, as MySQL does.

- **JSON_UNQUOTE(NULL) and JSON_QUOTE(NULL) are NULL**, as in MySQL. They
  returned '' and 'null', so `JSON_UNQUOTE(JSON_EXTRACT(doc, '$.missing'))`
  (how Laravel reads `col->path`) gave an empty string instead of NULL and
  `IS NULL` tests on it failed.
- **TIME(x) follows MySQL.** It keeps the fractional digits of its argument
  (TIME of a DATETIME(3) value has three; they were dropped) and reads TIME
  values past 23 hours, negative times and HHMMSS numbers (`TIME('25:00:00')`
  was NULL).

- **`@@sql_mode` reports the modes the engine follows.** It read "". It
  is now `STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION`:
  writes of bad values fail and division by zero errors. Tools that check
  for strict mode (Django warns without it) now see it. A session's
  `SET sql_mode` still overrides it.
- **A number compared with a string uses the string's leading number.**
  A number and a string that is not a number were compared as text, so
  `0 = 'abc'`, `1 = '1abc'` and `WHERE n = 'x'` (for n = 0) were false.
  Comparisons, IN, BETWEEN and IN subqueries now read the string as its
  leading number (0 when it has none), as MySQL does: `WHERE id =
  '5abc'` finds id 5. Sorting and grouping are unchanged.
- **Date functions read integers as MySQL date numbers only.** An
  integer that is not a valid date number used to be read as Unix seconds:
  DATE(1) was 1970-01-01, DATE_ADD(0, INTERVAL 1 DAY) was 1970-01-02 and
  YEAR(5) was 1970. Every integer now follows MySQL's number_to_datetime
  ranges: 101 is 2000-01-01, 1231 is 2000-12-31, and 0, 1, 100 and
  negatives are no date (NULL). The year-only strings '2024' and '2024-01'
  are no date, as in MySQL. Use FROM_UNIXTIME(n), or SQLite's
  DATE(n, 'unixepoch'), for Unix seconds.
- **Date functions read date numbers as MySQL does.** A number passed to
  a date function was read as Unix seconds: `DATE_ADD(20240101, INTERVAL 1
  DAY)` gave 1970-08-24, `YEAR(20231231)` 1970. A number of 6, 8, 12 or 14
  digits is now [YY]YYMMDD[hhmmss], as in MySQL; other numbers keep the old
  reading.

- **Strings in a boolean context follow MySQL.** A string tested as a
  condition (`WHERE f`, NOT, AND/OR, IF, CASE WHEN, CHECK) was true when not
  empty; MySQL takes the number at its start, so `'0'`, `'abc'`, `'0.0'`
  and `'true'` are false and `'2x'` is true. A query filtering on a VARCHAR
  flag holding '0' kept the row.

- **XOR, WITH ... UNION and string negation.** The logical XOR operator
  was not parsed; `WITH c AS (...) SELECT ... UNION SELECT ...` was a
  parse error; and unary minus of a string failed where MySQL negates its
  leading number (`-'3abc'` is -3, `-'x'` is 0). Found by running random
  SQL against the engine. Date-shaped strings still fail in a numeric
  context (`-'2024-01-31'`), as in arithmetic.

- **SHOW INDEX ... WHERE.** `SHOW INDEX|INDEXES|KEYS FROM t WHERE
  Key_name = 'x'` (which schema tools use) was a parse error; the condition
  now filters the rows by their columns, as in MySQL.

- **CAST to temporal types follows MySQL.** `CAST(x AS DATETIME)` and
  `CAST(x AS TIME)` returned the value as given ('2024-01-01' without its
  time, '12:30' without seconds, '2024-01-01 5:6:7' unpadded), ignored the
  precision of DATETIME(n)/TIME(n), and `CAST(20240101 AS DATE)` read the
  number as Unix seconds (1970-08-23). They are now normalized, rounded to
  the precision, and numbers are read as YYYYMMDD[hhmmss] (or YYMMDD...);
  an invalid value is NULL.

- **Recursive CTEs read only the rows they reach.** Each step of a
  recursive CTE (`FROM cat c JOIN t ON c.parent = t.id`) read the whole
  table, so walking 11 ancestors in a 40,000-row tree took 260 ms and a
  subtree 202 ms. A join to a CTE or derived result held in memory now
  looks the table's rows up by the result's values: under 1 ms and 16 ms.

- **Case-insensitive collations reach expressions and sorted joins.** In
  MySQL, LEFT(s, 3), UPPER(s), CONCAT(s, ...) and other string functions
  keep their argument's collation. On a case-insensitive column, GROUP BY
  LEFT(s, 3) now puts 'App', 'app' and 'APP' in one group, `UPPER(s) =
  'apple'` matches, DISTINCT of such an expression folds, and ORDER BY of
  joined, grouped (ORDER BY 1 included) and derived results (derived tables, views,
  information_schema, whose columns are case-insensitive as in MySQL)
  sorts case-insensitively, as in MySQL. MIN and MAX compare under the argument's collation too (MAX over
  'apple' and 'Banana' is 'Banana'). IN (SELECT ...), window MIN/MAX, UNION
  and GROUP_CONCAT(DISTINCT) still compare byte-wise.

- **LIKE escapes with a backslash, as in MySQL.** LIKE had no default
  escape character and the lexer read `'\%'` as `'%'`, so `LIKE '%\%%'`
  matched every row and bound patterns that ORMs escape (Django sends
  `%\%%` for `contains('%')`) matched too much. The backslash is now the
  default escape (ESCAPE '' turns it off) and string literals keep `\%`
  and `\_`, as MySQL does. Also: `-NULL` is NULL (it was an error),
  REGEXP_LIKE honors its match type (`'i'`, `'c'`, ...), REGEXP_REPLACE of
  NULL is NULL (it was ''), and EXTRACT accepts the composite units
  YEAR_MONTH, DAY_HOUR, DAY_MINUTE, DAY_SECOND, HOUR_MINUTE, HOUR_SECOND
  and MINUTE_SECOND.

- **CHAR values drop trailing spaces.** MySQL pads CHAR(n) values and
  strips trailing spaces when reading them, so `'ab  '` reads back as
  `'ab'` (length 2, equal to `'ab'`), extra trailing spaces are no "Data
  too long" error, and a UNIQUE CHAR column treats `'y  '` and `'y'` as
  one value. CHAR columns now store values without trailing spaces; rows
  written before keep theirs. VARCHAR keeps trailing spaces, as in MySQL.

- **Parenthesized queries.** `(SELECT ... ORDER BY ... LIMIT 2) UNION
  (SELECT ... LIMIT 1) ORDER BY ...` - what ORMs build for unions of
  sliced querysets - and `(SELECT ...) ORDER BY ...`, `((SELECT ...) UNION
  (SELECT ...))` and `FROM ((SELECT ...) UNION ALL (SELECT ...)) t` were
  parse errors. Each parenthesized query keeps its own ORDER BY and LIMIT,
  and an ORDER BY/LIMIT after the last parenthesis applies to the whole
  result, as in MySQL.

- **MySQL error codes and messages.** DROP TABLE of a table another
  table's foreign key references fails with 3730 (it was 1105), and
  1054, 1061, 1136, 1146, 1264, 1265 and 1406 carry MySQL 8's wording
  ("Unknown column 'x' in 'field list'", "Table 'db.t' doesn't exist",
  "Duplicate key name 'ix'", "Data too long for column 'c' at row 1", ...)
  instead of the engine's. A duplicate on a case-insensitive UNIQUE column
  reports the value written ('A'), not the lower-cased index key.

- **MySQL function semantics.** Found by running the same statements on
  MySQL 8.4 and on the server:
  - INSTR, LOCATE, POSITION, FIELD, STRCMP and FIND_IN_SET compare under
    the arguments' collation: on a case-insensitive column, INSTR(name,
    'g') finds 'G', FIELD(name, 'WIDGET') matches 'Widget'.
  - A JSON null at a path is a JSON value, not SQL NULL: `j->'$.w' IS
    NULL` is false for `{"w": null}`, `j->>'$.w'` is 'null' and
    JSON_TYPE is 'NULL'. A missing path is still SQL NULL.
  - QUOTE escapes quotes, backslashes, NUL and Ctrl-Z with a backslash and
    quotes numbers, as MySQL does (it doubled quotes, SQLite's form).

- **AFTER INSERT and AFTER UPDATE triggers fire row by row.** A
  multi-row INSERT or UPDATE fired its AFTER triggers once all its rows
  were written, so a trigger that reads the table (a running count, a log
  of totals) saw the whole statement's rows at every firing. They now fire
  right after each row is written, as in MySQL. RETURNING is evaluated
  after them; an error in either still rolls the whole statement back.
  BEFORE UPDATE triggers still all run before the first row is written.

- **Correlated subqueries on unindexed columns no longer rescan the inner
  table per row.** `UPDATE c SET total = (SELECT SUM(amount) FROM o WHERE
  o.cid = c.id)` and `DELETE FROM c WHERE NOT EXISTS (SELECT 1 FROM o
  WHERE o.cid = c.id ...)` read all of `o` once per row of `c` when
  `o.cid` had no index: 2.5 and 2 minutes for 4,000 x 40,000 rows. A
  column looked up by equality 16 or more times in one statement now gets
  a hash index for the rest of the statement: 0.7 s and 0.6 s; a
  correlated EXISTS in a SELECT went from 6.4 s (10,000 rows) to 0.1 s.

- **Long IN lists are hash lookups.** `x IN (v1, ..., vN)` evaluated and
  compared every item for every row, so the IN lists ORMs build for
  prefetching cost O(rows x items) when no index serves them: 2,000 items
  over 40,000 rows took 2.7 s, now 30 ms. A list of 32 or more literals or
  placeholders is turned into a value set once per statement (shared with
  parallel workers, which now also share the statement's cached subquery
  results); matches are confirmed with the usual comparison, so mixed
  types, NULL items and case-insensitive collations behave as before.

- **Running totals with an explicit window frame are linear.** A framed
  window aggregate summed every row's whole frame, so `SUM(x) OVER (ORDER
  BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)` was quadratic:
  10.7 s over 40,000 rows (the default frame took 34 ms). Frames starting
  at UNBOUNDED PRECEDING (ROWS or RANGE, any end) now extend one
  accumulator: 31 ms. Results are unchanged, float sums included.

- **Range lookups inside a transaction read only its rows in the range.**
  Range, `LIKE 'prefix%'` and integer primary-key range lookups inside a
  transaction no longer add every row the transaction has written to their
  candidates; they add only its rows inside the range, from sorted keys kept
  with the pending index overlay. A transaction running one such lookup per
  INSERT was quadratic: 8,000 INSERTs each followed by a `ts BETWEEN` range
  read took 21 s, now 0.3 s; deleting in small ranges went from 1.8 s to
  0.1 s.

- **Broad index lookups are cheaper, and ORDER BY ... LIMIT over them
  walks in order.** A lookup by a single-column non-unique index listed
  its matches through a range scan that copied and sorted the value's
  whole range; it now reads the row keys from the index's sorted key set
  (`COUNT(*) WHERE status = ?` on a third of 200,000 rows: 78 -> 55 ms;
  a correlated EXISTS over 10,000 users: 386 -> 288 ms). `WHERE status =
  ? ORDER BY created_at DESC LIMIT 20` sorted every match: when the value
  has enough index entries that walking the ORDER BY column's order is
  cheaper (decided by counting entries only up to that point), the walk
  is used: 93 -> 2 ms.

- **A join whose WHERE narrows only the joined table no longer reads the
  whole main table.** `SELECT ... FROM posts p JOIN users u ON u.id =
  p.user_id WHERE u.email = ?` (Django's `filter(user__email=...)`,
  Rails' `joins(:user).where(users: {...})`) gave the main table nothing
  to look up, so every post was read: 207 ms on 200,000 posts. When only
  inner joins are involved, the joined table's rows are now found through
  the WHERE conditions that name only it, and the main table's rows
  through the ON column's index for their values (40 us). EXPLAIN
  reports it.

- **Foreign keys get an index, as in InnoDB.** A foreign key whose
  columns no index or primary key starts with now gets one, named after
  the constraint or, for an unnamed key, after its first column (MySQL
  8.4's names; prefixed with the table when another table uses the name).
  Without it every parent DELETE/UPDATE read the whole child table and
  `WHERE parent_id = ?` scanned it, and ORMs written for MySQL (Prisma,
  Laravel's `foreignId()->constrained()`, TypeORM, Sequelize) do not
  declare the index. CREATE TABLE and ALTER TABLE ADD FOREIGN KEY create
  it; existing databases get theirs on open. Dropping an index a foreign
  key needs is refused with MySQL's error 1553; the implicit index gives
  way to a user's index of the same name (dumps write it as a CREATE
  INDEX after the table) or one that serves the key. 100 cascading parent
  deletes over 40,000 child rows: 2.5 s -> 0.7 s, independent of the
  child table's size.
- **Self-referencing and cyclic ON DELETE CASCADE work with an index on
  the key.** The cascade reached the row being deleted and deleted it
  first; the statement then failed with "failed to delete from index
  ...: key not found" (direct path). A row the cascade already deleted is
  now skipped.

- **A column-level UNIQUE is a unique index, as in MySQL.** An unnamed
  `email VARCHAR(255) UNIQUE` (what every ORM emits) had no index: each
  INSERT, UPDATE and COMMIT checked it by reading and decoding the whole
  table, and `WHERE email = ?` scanned it. Loading 40,000 rows into such
  a table took 7 min 24 s and each later INSERT 46 ms (growing with the
  table); they now take 0.8 s and a constant few ms, and the lookup went
  from 19.5 ms to 13 us. The index is named after the column (prefixed
  with the table name when another table already uses the name), so
  `ALTER TABLE t DROP INDEX email` - which ORMs emit to drop such a
  constraint and which failed with "index not found" - now removes it,
  and SHOW INDEX lists it. CREATE TABLE, ADD COLUMN and MODIFY/CHANGE
  create it; databases created before get theirs when opened (a table
  whose rows already hold a duplicate keeps the old check and is logged).
  Dumps write the constraint as `CREATE UNIQUE INDEX` after the table.
  An INSERT inside a transaction no longer rescans the transaction's
  buffered writes for each unique index (80,000 INSERTs: 37.8 s -> 1.1 s).
- **ON UPDATE CASCADE of a self-referencing key with a unique index
  works.** The cascade reached the row being updated, and the update then
  failed with "failed to delete from index ...: key not found" (direct)
  or a duplicate of the row's own new value (buffered). The update now
  applies over the row as the cascade left it.

- **Statements inside a transaction no longer slow down with every row
  it wrote.** Index trees learn a transaction's rows only at COMMIT, so
  once a transaction had written to a table every index lookup added
  every key it had written and evaluated the WHERE on each: 20,000
  `UPDATE ... WHERE id = ?` in one transaction took 139 s, and lookups by
  a secondary or UNIQUE index or `IN (...)` grew the same way. Point
  lookups now name only their rows: a primary key lookup its key, an
  index lookup the index's rows plus the transaction's own rows for the
  value (a per-transaction overlay of its buffered index updates). Those
  20,000 UPDATEs take 0.3 s. Range lookups still add every written key.

- **`SELECT ... FOR UPDATE` over joins, aggregates and subqueries locks
  rows.** Only single-table queries locked their rows; a joined FOR
  UPDATE (Django's `select_for_update().select_related()`, Rails' `lock`
  with joins) locked nothing, so concurrent read-modify-writes through it
  failed at COMMIT or could lose updates. The rows of every joined base
  table are now locked, as in InnoDB, through each table's primary key;
  `FOR UPDATE OF t` limits the tables, `ORDER BY ... LIMIT n` locks the
  first n results' rows only, and a NULL-extended LEFT JOIN side locks
  nothing. Tables without a primary key, views, derived and partitioned
  tables are not locked. Statements of this shape now wait for other
  transactions' locks where they used to run on.

- **`SELECT ... FOR UPDATE` locks through indexes.** The pass that locks
  and records the returned rows read and sorted the whole table even for
  `WHERE id = ?`: on 20,000 rows such a transaction took 12.9 ms against
  85 us without FOR UPDATE. It now reads only the rows the primary key or
  an index finds for the WHERE (the same candidates the SELECT itself
  uses), so both cost the same.

- **Duplicate-key errors (1062) read as MySQL 8's.** The message names
  the key with its table and joins composite values with '-':
  `Duplicate entry '1-1' for key 'u.ab'` (was `'1, 1' for key 'ab'`), and
  an UPDATE that moves a row onto a taken primary key reports `Duplicate
  entry '1' for key 'u.PRIMARY'` instead of `PRIMARY KEY constraint
  failed: duplicate key '1'`. Engine errors are now
  `*catalog.DuplicateKeyError` (table, key, value); applications that
  matched the old key-only text must accept the `table.key` form.

- Writes take row locks, as in InnoDB. A transaction that updates, deletes or inserts a row another open transaction has written now waits for that transaction and then works on its committed row; it used to run on and fail at COMMIT with a conflict (1213), which applications that do not retry saw as an error (sysbench `oltp_read_write`, 16 threads: 30 errors a second). Autocommit statements wait the same way. Inserting a key another transaction inserted waits and then fails as a duplicate (1062). A wait that would close a lock cycle fails with 1213 and rolls the whole transaction back (InnoDB's deadlock victim); a wait over 50 s fails with 1205 ("Lock wait timeout exceeded"). An embedded `Tx` rolled back that way returns `engine.ErrTxRolledBack` from later statements and Commit. `SELECT ... FOR UPDATE` (single-table queries) locks the rows it returns, so the read-modify-write pattern (`SELECT v ... FOR UPDATE; UPDATE ... SET v = <v + 1>; COMMIT`) no longer fails at COMMIT under concurrency: 8 workers x 10 rounds used to fail, now all commit. UNIQUE values are locked as well: a transaction inserting a value another open transaction inserted waits, then fails at its INSERT with a duplicate error (or proceeds if the other rolled back); it used to succeed at the statement and fail at COMMIT, outside the savepoint ORMs such as Django's `get_or_create` wrap the INSERT in.
- Commits no longer hold their locks while they wait for the WAL fsync. A commit logs its records and applies its rows under its commit locks, releases them, and then waits until the records are durable; it is still acknowledged only after that. Commits touching the same rows or lock shards used to queue behind each other's fsync. sysbench on NVMe, 16 threads, 80,000 rows: `oltp_read_write` 360 -> 1,199 transactions/s (p95 113 -> 18 ms), `oltp_update_index` 799 -> 1,203/s (p95 43 -> 17 ms). As in InnoDB, other sessions can read a commit's rows before its fsync completes; a commit that read them is logged after them and cannot become durable without them (see the next entry).
- The server uses far less memory. Measured with sysbench (1M rows, 340 MB data file, 16 clients): steady RSS 3.6 GB -> 1.8 GB, live heap 1.8 GB -> 0.8 GB, and no more 5 GB spikes when clients connect. Three causes: every table and index tree kept its last checkpoint's serialized copy (`flushBuf`, released now after a flush); the statement cache kept up to 1000 bulk INSERTs with their values inline, text and AST (statements over 32 KiB are no longer cached); and a MySQL `COM_STMT_PREPARE` of an aggregate or join, which the server runs with LIMIT 0 and NULL parameters to learn the columns, read (and for atomic scans copied) whole tables. LIMIT 0 aggregates and joins read nothing now, and an INNER or LEFT join with no left rows does not read the joined table.
- Writes from a single client no longer wait 5 ms each. In the default `SyncNormal` mode every commit waited for the WAL's 5 ms sync timer, so one connection managed about 200 writes per second (sysbench `oltp_insert`/`oltp_update_index`). A commit now starts the fsync at once and commits that arrive while it runs share the next one (leader-based group commit, `WAL.EnableAdaptiveGroupCommit`); commits are still durable when they return. On tmpfs a single client went from 200 to about 11,000 writes per second, and 16 clients reached 50,000-88,000.
- The MySQL server writes each command's response with one write call instead of two per packet, so a 100-row result no longer costs 200 system calls: sysbench range queries take 0.26 ms instead of 1.65 ms and point selects 0.04 ms instead of 0.10 ms. Responses are flushed at 64 KiB and before the server reads from the client.
- Aggregates over whole tables are faster: at a million rows `COUNT(*)` takes 0.15 s instead of 1.3 s (it validated every row as JSON and sorted a copy of the table), `COUNT(*) ... WHERE`, `MIN`/`MAX` and integer `SUM`/`AVG` scan without sorting (about 40% faster), and `SELECT MIN(id), MAX(id)` reads the primary key's ends instead of the table.
- information_schema and SHOW CREATE TABLE report columns declared `INTEGER` as `int` (MySQL's meaning) instead of `bigint`, and `BOOLEAN DEFAULT true/false` defaults as `'1'`/`'0'`, so ORMs that compare their schema with the database (Prisma) see no difference. Values keep the engine's 64-bit range.
- Case-insensitive collations are honored. Every string comparison used to be byte-wise whatever COLLATE a column or table declared, while information_schema reported the declared `*_ci` collation: `WHERE email = 'ALICE@X.ORG'` missed `alice@x.org`, UNIQUE accepted both, and a MySQL dump (whose tables say `COLLATE=utf8mb4_0900_ai_ci`) lost MySQL's semantics on import. Columns with a `*_ci` collation (their own, or the table default from `COLLATE=` or a `CHARSET=`-only option) now compare case- and accent-insensitively in WHERE, JOIN, LIKE, IN, BETWEEN, GROUP BY, DISTINCT, COUNT(DISTINCT), ORDER BY and UNIQUE, as MySQL 8.4 does (verified against it); `BINARY x`, `x COLLATE name` and `LIKE BINARY` work. Tables without a declared collation stay binary (`utf8mb4_bin`). Collation names are stored as utf8mb4 equivalents (`NOCASE` becomes `utf8mb4_general_ci`). Indexes on such columns created before this release keep binary keys and are not used for those lookups until `REINDEX`. A primary key with a `*_ci` column gets a hidden unique index of folded keys (not shown by SHOW INDEX, SHOW CREATE TABLE or dumps), so 'Bob' and 'bob' are one key; tables created before this release keep a byte-wise primary key.
- An AUTO_INCREMENT column given 0 gets the next value, as in MySQL, unless the session's sql_mode has `NO_AUTO_VALUE_ON_ZERO` (mysqldump sets it, so dumped 0 ids are kept). 0 was stored as given, so a second 0 was a duplicate key.
- DECIMAL(p,s) result columns that name a table column go to MySQL clients as NEWDECIMAL with scale s and each value written with s decimals (`2.50`), as MySQL sends them; they went out as DOUBLE (`2.5`). Drivers return them as exact strings (mysql2, PyMySQL `Decimal`, Connector/J `BigDecimal`).
- A JSON column refuses text that is not a JSON document (MySQL error 3140, SQLSTATE 22032); it stored any string. Store a JSON string as `'"text"'`.
- The reported collation is `utf8mb4_bin` (information_schema, `SHOW CREATE TABLE`/`DATABASE`, `@@collation_*`, `COLLATION()`), which is how strings compare: case- and accent-sensitive, whatever a column declares. It claimed MySQL's case-insensitive `utf8mb4_general_ci`, so tools, and MySQL loading a dump, assumed other semantics. Case-insensitive collations are not implemented.
- BEFORE INSERT triggers run before the row is checked and encoded (as in MySQL), so they can fill or correct a row: a NOT NULL column a trigger sets is accepted. They used to run after validation.
- `SHOW CREATE TABLE` returns MySQL's DDL: backquoted names, the declared column types (`decimal(10,2)`, `varchar(20)`), `AUTO_INCREMENT`, the table's `KEY`/`UNIQUE KEY` index clauses, constraints and `ENGINE=InnoDB`. It used to print the engine's dialect without secondary indexes, so a mysqldump of the server lost every index and could not be loaded into MySQL. The CLI `.schema`/dump keep the engine dialect.
- Unaliased expression columns are named after their text in the query, as MySQL and SQLite name them (`COUNT(id)`, `a + 1`, `1`, and `'x'` as `x`), instead of `expr` or the bare function name (`HEX()`).
- The server reports MySQL version `8.0.36-CobaltDB` (was `5.7.0-CobaltDB`, which clients requiring MySQL 8, such as Django, refused).
- Writes respect declared sizes, as in MySQL's strict mode: a value longer
  than `VARCHAR(n)`/`CHAR(n)` characters is rejected ("data too long",
  MySQL error 1406), `TINYINT`, `SMALLINT` and `MEDIUMINT` (signed or
  `UNSIGNED`) reject values outside their range (1264), and `DECIMAL(p,s)`
  values are rounded to `s` decimals (half away from zero: 1.005 stores as
  1.01) and rejected past `p-s` integer digits. Such values used to be
  stored as given. `INT` and `INTEGER` keep the 64-bit range of the
  engine's integer type, and information_schema reports `INTEGER` columns
  as `bigint`. Only tables created after declared types were recorded are
  affected.

- Over the MySQL protocol, `"text"` is a string literal, as in MySQL's
  default sql_mode (`WHERE name = "bob"` failed with "column not found:
  bob"); `SET sql_mode` with `ANSI_QUOTES` or `ANSI` makes double quotes
  identifiers again, and `@@sql_mode` reports the value set. The engine
  API and the native protocol keep reading `"text"` as an identifier.

- Columns keep their declared type (`ColumnDef.SQLType`). MySQL clients
  get DATETIME, TIMESTAMP, DATE, TIME and JSON result columns typed as such
  (a JavaScript `Date`, a `time.Time` with go-sql-driver's `parseTime`, a
  parsed JSON object in mysql2) instead of strings, with temporal values in
  the binary protocol's packed form; `information_schema.COLUMNS`,
  DESCRIBE and SHOW COLUMNS report the declared type (`int`,
  `varchar(255)`, `datetime(6)`, `decimal(10,2)`, `int unsigned`) instead
  of `bigint`/`text`/`double`. Tables created before this keep the old
  reports. Values are stored as before.

- MySQL error packets carry MySQL's error codes and SQLSTATEs: duplicate
  key 1062 (23000), foreign key 1452/1451, NOT NULL 1048, CHECK 3819,
  unknown table 1146 (42S02), unknown column 1054 (42S22), syntax 1064,
  table exists 1050, division by zero 1365, a commit conflict 1213 (40001,
  "retry the transaction"), timeouts 3024 and so on; unclassified errors
  are 1105 (HY000). Every statement error used to be error 1 with SQLSTATE
  42000, so ORMs could not recognize unique violations or retryable
  conflicts. Error messages keep slashes in values; only file system paths
  are redacted (everything after the first "/" was cut).

- MySQL statement size follows `max_allowed_packet` (new
  `-mysql-max-allowed-packet` flag and `[mysql] max_allowed_packet` config
  key, default 64 MiB like MySQL 8). The server accepted statements of at
  most 10,000 bytes, while reporting `@@max_allowed_packet` = 64 MiB, and
  closed the connection on a larger one without an error, so any sizeable
  bulk INSERT or mysqldump import failed with "invalid connection". A
  statement over the limit now gets error 1153. The parser's limits rose
  from 1 MiB, 65,536 tokens and 4,096 list items (IN lists, VALUES rows) to
  64 MiB, 4M tokens and 1M items, and result values from 1 MiB to a full
  16 MiB protocol packet per row.

- MySQL connections follow MySQL's transaction rules. `SET autocommit = 0`
  (the default of Python's DB-API drivers such as PyMySQL and mysqlclient)
  was ignored: every write committed at once and a later ROLLBACK could not
  undo it. With autocommit off, a write or `SELECT ... FOR UPDATE` now
  begins a transaction that lasts until COMMIT or ROLLBACK, and setting
  autocommit back on commits it. COMMIT and ROLLBACK without a transaction
  are no-ops (they failed with "no transaction in progress", and connection
  pools that reset connections with ROLLBACK discarded them), and BEGIN
  inside a transaction commits it first. OK and EOF packets report the
  session's autocommit and in-transaction status instead of a constant.
  The embedded API (`DB.Exec` without a session) is unchanged.

- A join step that materializes more than `ConnectionPool.MaxIntermediateRows`
  rows (default 10,000,000; negative = unlimited) fails with
  `catalog.ErrQueryTooLarge`. Joined rows are held in memory, and a join
  without a usable condition grew until the process ran out of memory
  (9 million rows took about 2 GB in 3 seconds, far inside the default 60 s
  query timeout). A cross join also pre-allocated left x right result
  slots before filtering; pre-allocation is now capped.

- `Dockerfile.backup` and the compose `backup` sidecar are removed: they
  tarred the live data volume, which is not a consistent backup. Use the
  server's scheduled hot backups (`COBALTDB_BACKUP_DIR`) instead.
- Go SDK (`sql.Open("cobaltdb", dsn)`): the DSN now always names the local
  data file — a bare path, `file:PATH?cache=N`, or `database=PATH`. A bare
  path and the documented `file:` form used to be ignored, silently opening
  `./cobaltdb`. Host, port, user, password and TLS settings, which were
  silently ignored, are now rejected with `ErrRemoteNotSupported`: the SDK
  runs the database in-process; use a MySQL driver to reach a server.
- **Single-process ownership**: a database file is locked for the life of the
  handle; a second open (another process, or the same process) fails.
- **CSV foreign data wrapper is disabled by default**: allow directories with
  `Options.Security.FDWAllowedDirs` / server flag `-fdw-allowed-dir`.
- **Strict server config file**: unknown keys, unparsable values or a missing
  `-config` file stop startup; `config/cobaltdb.conf` lists the supported keys.
- **Column types enforced**: INTEGER/REAL columns reject non-numeric values and
  out-of-range integers; fractions stored in INTEGER columns are rounded.
- **Stricter SQL**: unknown columns in a single-table SELECT list, unknown or
  out-of-range ORDER BY/GROUP BY references, extra aggregate arguments,
  multi-column IN subqueries, ambiguous unqualified columns in base-table joins
  and unknown date modifiers are errors.
- **Transactions**: `BeginWith(Serializable)` is refused; read-only
  transactions reject writes when issued; buffered writes per transaction are
  capped (`ConnectionPool.MaxTransactionWriteBytes`, default 512 MiB).
- **Hot backup** refuses schema DDL while the copy runs.
- **cobaltdb-migrate** requires `-dsn` and defaults to `-driver mysql`.
- **Docker image** runs as UID/GID 1000 directly; the default compose binds its
  ports to 127.0.0.1 and requires `COBALTDB_ADMIN_TOKEN`.

### Fixed (data loss and integrity)

- **An unknown column went unnoticed when no row was read.** Names were
  resolved per row, so on an empty table, an index lookup finding nothing
  or an information_schema filter matching no table, `WHERE nope = 1`
  returned no rows and `COUNT(nope)` 0, where MySQL fails with 1054.
  Single-table SELECTs now check their WHERE and select list before
  reading. A prepared SELECT that fails also reports its own error (the
  server retried it as a statement and answered "unsupported statement
  type").
- **Atlas's schema inspection failed and differed from MySQL's.**
  information_schema.COLUMNS lacked SRS_ID; CHECK_CLAUSE,
  GENERATION_EXPRESSION and SHOW CREATE TABLE now write column names in
  backticks as MySQL does ("(`balance` >= 0)"), and a BIT default reads
  b'101' instead of (X'05'). Atlas's inspection output and schema diff
  are now identical for MySQL and CobaltDB, and `atlas schema apply`
  creates the schema in CobaltDB (a separate empty server serves as its
  dev database: CobaltDB has one namespace for all database names).
- **JDBC metadata differed from MySQL's.** Compared with Connector/J's
  DatabaseMetaData and ResultSetMetaData on the same schema: view columns
  were reported as nullable `text` (now the type, nullability, default
  and comment of the table column they read; outer-joined ones nullable),
  a TEXT column's CHARACTER_OCTET_LENGTH was 262140 (65535), index
  CARDINALITY was NULL and SHOW INDEX's 0 (the table's row estimate now),
  and `SHOW COLUMNS FROM t FROM db` (getBestRowIdentifier) was a parse
  error (a database qualifier is accepted on SHOW COLUMNS/INDEX).
  Result columns now carry MySQL's types and lengths: VARCHAR(n) as
  VAR_STRING of n*4 bytes, CHAR(n) as STRING, TEXT types as BLOB with a
  text character set, ENUM/SET as STRING with their flag, COUNT as NOT
  NULL, and text columns are utf8mb4 (45) rather than utf8mb3 (33);
  every character column used to report a precision of 21845. After
  these, every DatabaseMetaData call and the ResultSetMetaData compared
  match MySQL's except SUM's DECIMAL precision.
- **Result columns carried no table metadata.** MySQL sends, for a column
  read from a table, its database, the table's alias and name, the
  column's name and its key flags (NOT_NULL, PRI_KEY, UNIQUE_KEY,
  MULTIPLE_KEY, AUTO_INCREMENT, PART_KEY, NO_DEFAULT_VALUE; columns of an
  outer-joined table are nullable). CobaltDB sent only names, so
  phpMyAdmin answered every query with "Current selection does not
  contain a unique column" and disabled grid editing (DBeaver and JDBC
  updatable result sets read the same metadata). Flags match MySQL 8.4's
  for plain, joined and grouped queries.
- **phpMyAdmin's server pages failed**: `CAST(x AS CHAR CHARACTER SET
  utf8)` was a parse error (its database list), the status page needs
  Bytes_received/Bytes_sent (now counted), information_schema.PLUGINS was
  missing, and SHOW BINLOG EVENTS was a parse error (it returns no rows:
  there is no binary log).
- **Dolibarr could not be installed.** Its demo dump declares spatial
  columns (`geopoint point`), a parse error; spatial types (GEOMETRY,
  POINT, LINESTRING, POLYGON, the MULTI* types, GEOMETRYCOLLECTION, with an
  optional SRID) are now binary columns under MySQL's type names (no
  spatial functions yet). Its upgrade scripts repeat schema changes and
  skip the ones MySQL reports as already done; CobaltDB's errors now carry
  MySQL's codes and texts: 1060 Duplicate column name, 1054 Unknown column
  (MODIFY/CHANGE), 1826 Duplicate foreign key constraint name, 3822
  Duplicate check constraint name, 1091 for DROP FOREIGN KEY / DROP COLUMN
  of a missing one, 1072 for an index on a missing column.
- **FLOAT(M,D)/DOUBLE(M,D) values lost their fixed decimals in text
  results.** MySQL writes them with D digits (Dolibarr's double(24,8)
  prices read "10.50000000" in PHP); CobaltDB sent "10.5". Binary results
  keep sending the floating-point value, as MySQL does.
- **BIT columns reached clients as integers, which made Metabase grant
  administrator rights.** MySQL sends BIT(n) as the BIT type with the
  value's bytes (b'1' is `\x01`), and JDBC reads BIT(1) as a Boolean.
  CobaltDB sent 0/1 as BIGINT; in Clojure 0 is truthy, so every user
  created through Metabase's API was taken for a superuser and added to
  the Administrators group. BIT columns are now declared as BIT and sent
  as big-endian bytes in text and binary results, byte-identical to
  MySQL.
- **UPDATE and DELETE through an index failed their COMMIT when another
  transaction changed an unrelated row.** The index paths recorded a
  read of every candidate row, matching the WHERE or not; with an index
  on a shared prefix (Quartz's `(SCHED_NAME, TRIGGER_STATE)`) that was
  every row, so Metabase's scheduler got "transaction conflict" on most
  commits. Only rows the statement changes are recorded now, as on the
  scan paths. A read conflict at COMMIT now names its table.
- **Derived set operations lost their column types.** `SELECT * FROM
  (SELECT ... UNION ALL SELECT ...) x` sent DATETIME and DATE columns as
  strings (Metabase's search failed with a 500); their branches' common
  declared type now applies, and a NULL branch takes the other branch's
  type, also in a top-level UNION.
- **String functions saw a DECIMAL as a float.** MySQL gives string
  functions and LIKE a DECIMAL's text with its scale: LENGTH(1.50) is 4,
  LPAD(amt, 8, '*') of 1.50 is '****1.50', MD5(amt) hashes '1.50' and
  `amt LIKE '%.50'` matches. CobaltDB passed 1.5 (only CONCAT and CAST AS
  CHAR kept the scale). QUOTE, LENGTH, LEFT/RIGHT/SUBSTRING, LPAD/RPAD,
  REPLACE, REVERSE, UPPER/LOWER, TRIM, INSTR/LOCATE, MD5/SHA*, TO_BASE64,
  ELT, the REGEXP functions and LIKE now do. HEX of a fraction rounds
  (HEX(1.5) is 2), as in MySQL.
- **CREATE TABLE ... LIKE made inherited column collations explicit**, so
  SHOW CREATE TABLE of the copy printed CHARACTER SET/COLLATE for them.
- **HAVING on a grouped column outside the SELECT list read the wrong
  value.** The result row was evaluated with the table's columns, so a name
  read whatever result column sat at the table column's position:
  `SELECT COUNT(*) FROM t GROUP BY id HAVING id > 1` returned no rows, and
  a column past the end of the result failed with "Unknown column"
  (Shlink's domain list). HAVING now sees the result columns first, then
  the group's table or joined row.
- **ON DUPLICATE KEY UPDATE failed with a duplicate key instead of
  updating** when a value was non-deterministic or needed converting:
  the conflicting row was looked up with the value expressions as written,
  so `RAND() * 100` was evaluated again and a fraction for an INT key was
  compared unrounded (Shlink's visit counters failed on most visits). Such
  values are evaluated once and converted as the INSERT stores them, for
  the lookup and for VALUES()/row-alias references too.
- **`DEFAULT NULL COLLATE x` lost the column's collation.** The COLLATE
  after a default was parsed as part of the default (information_schema
  showed the default as "NULL COLLATE x") and the column kept the table's
  collation; it is now the column's, as in MySQL (Doctrine writes columns
  this way).
- **Stopping the server always took 10 seconds** (30 with a client
  running a statement), so `docker stop`, which kills after 10 s, never let
  it shut down cleanly. The drain step waited out `-drain-timeout` whatever
  was running. Components now drain (`server.Drainer`): the MySQL server
  stops accepting, closes idle connections at once (an open transaction
  rolls back, as at a MySQL shutdown) and waits only for commands in
  progress, which still get their results; statements running past the
  timeout are canceled when it closes. An idle server stops in about
  0.3 s.
- **Kimai could not be installed.** Three MySQL behaviors its migrations
  rely on were missing: `#` line comments (a statement of only
  `#prevent empty warning` was a syntax error; the MySQL protocol now
  answers it with OK, as MySQL does); `DROP PRIMARY KEY, ADD PRIMARY KEY
  (id)` in one ALTER TABLE, which MySQL applies as one key change, failed
  when the same statement added `id INT AUTO_INCREMENT` (the column was
  left without a key in between; now `Catalog.ReplacePrimaryKey`); and the
  error for an unkeyed AUTO_INCREMENT column is MySQL's 1075.
- **Floating-point column types were reported as declared.**
  information_schema and SHOW CREATE TABLE showed `double precision` and
  `float` for REAL; MySQL reports `double` for REAL, DOUBLE PRECISION and
  FLOAT(p > 24), and NUMERIC_PRECISION/SCALE from a `(M,D)` form.
- **A qualified star returned the columns of every copy of a table
  joined under an alias.** `SELECT assets.* FROM assets LEFT JOIN assets
  AS assigned_assets ...` expanded `assets.*` to both copies' columns (92
  instead of 46), so a client reading rows by column name got the second
  copy's NULLs: Snipe-IT's asset search listed every asset with id 0. An
  aliased table is now named by its alias only, as in MySQL (a qualifier
  no table matches that way keeps the old, lenient reading).
- **ALTER TABLE ADD COLUMN stored the DEFAULT in existing rows as
  written.** Laravel's `boolean('x')->default(0)` emits `DEFAULT '0'`, and
  the backfill kept the text '0' in a TINYINT column (new rows got the
  number), so dumps, JSON functions and clients saw strings. The default
  is now converted like an INSERT converts it.
- **`SELECT t.* FROM t JOIN u ... ORDER BY id` failed with "Column 'id'
  is ambiguous".** An unqualified ORDER BY/GROUP BY name in a join
  resolves to the select list first; a qualified star now counts as its
  table's columns there, as in MySQL (Snipe-IT's asset list). A bare `*`
  stays ambiguous, as in MySQL.
- **Mautic's segment rebuilds failed.** A keyword MySQL does not reserve
  written as an alias without AS (`SELECT count(id) count, max(id) maxId
  FROM (...) sss`, `FROM leads count`, `(SELECT ...) date`) was a parse
  error ("unexpected token after statement: count"), so
  `mautic:segments:update` and segment searches failed. Select items,
  tables and derived tables now take such keywords as aliases, as MySQL
  does; `INSERT INTO t VALUE (...)`, MySQL's synonym of VALUES, parses
  too. Mautic 5 then installs, builds segments and runs campaigns with the
  same results as on MySQL 8.4 (`TestKeywordAliasesWithoutAs`).

- **ALTER EVENT during a scheduled run was undone.** The event scheduler
  wrote back the copy of an event it read before running the body, so an
  `ALTER EVENT ... DISABLE` (or any other change) made while a body ran
  was reverted and a disabled event kept running. A run now records only
  its time (and, for a finished ON COMPLETION PRESERVE event, DISABLED) on
  the current definition (`Catalog.RecordEventRun`), and an event disabled
  or dropped since the scheduler read the list is skipped
  (`TestEventRunKeepsConcurrentAlter`; `TestScheduledEvents` failed under
  load).

- **Large transactions held more than twice the memory they needed.** A
  transaction keeps its rows in memory until COMMIT, and Zabbix's install
  (one transaction of 286,000 rows) took the server past 1 GB. Every
  INSERT statement recorded a 712-byte undo entry for the AUTO_INCREMENT
  counter, which ROLLBACK never restores (it leaves a gap, as in MySQL);
  the transaction manager kept its own copy of every inserted row; and
  every row lock made a wake-up channel that only a waiting transaction
  needs (now made by the first waiter). One-row INSERTs went from ~1,900
  to ~850 bytes per row (`TestLargeTransactionMemoryPerRow`), 100-row
  INSERTs from ~1,400 to ~1,150. A finished transaction's state no longer
  keeps a large transaction's slices and maps in the pool, and a row lock
  shard drops its map once a large transaction's locks are released.

- **Comma joins built the cartesian product.** `FROM p, i, h WHERE
  p.itemid = i.itemid AND i.hostid = h.hostid` joined every row with every
  row before the WHERE filtered them: three tables of 2,000 rows failed
  with the 10,000,000 intermediate-row limit, and Zabbix's configuration
  sync took the server past 3 GB of memory. The WHERE conjuncts a join
  without a condition of its own (comma list, CROSS JOIN, JOIN without ON)
  can evaluate are now copied into its condition, as MySQL's optimizer
  uses them, so indexed and hash joins serve the query
  (`whereConditionsIntoJoins`). Only conjuncts that cannot fail are copied
  (comparisons, IS NULL, IN lists, BETWEEN and LIKE over qualified columns
  of the tables joined so far, with AND/OR/NOT): the join evaluates them on
  row pairs the WHERE never sees. Statements with RIGHT or FULL joins are
  left alone.
- **An empty table or index held ~2 MB of memory.** Each of a tree's 256
  shards made its maps with room for 64 entries; Zabbix's schema (~200
  tables, ~600 indexes) took 1.4 GB before its first row. Shard maps now
  grow on use (62 KB per empty tree).
- `DELETE b FROM a, b WHERE ...`: a DELETE target other than the first
  FROM table was a parse error. The targets may name any table of the FROM
  list (`DeleteStmt.KeepFrom` when the first is only joined); a target
  missing from it is MySQL's 1109 "Unknown table 't' in MULTI DELETE".

- **A crash after a transaction of more than 100,000 rows made the
  database unopenable.** WAL recovery buffers a transaction's records until
  its commit record. Past 100,000 pending records (or 256 MiB) it declared
  the log corrupt ("pending WAL recovery record count exceeds maximum
  100000"), so after an unclean shutdown every committed row of the
  database was out of reach. Zabbix's installer loads ~286,000 rows in one
  transaction. Records are capped at 16 MiB each and are read from the log,
  so the buffer cannot outgrow the WAL file: the record count limit is
  gone, and the byte budget is the WAL file's size (at least 256 MiB).
- `CREATE DATABASE` recorded the name only in memory until the next DDL or
  checkpoint, so a crash right after it lost the name (DROP DATABASE and
  SHOW DATABASES no longer knew it). It is now persisted like DDL.

- **Grafana 11's migrations failed.** `ALTER TABLE t DEFAULT CHARACTER SET
  x COLLATE y, MODIFY ...` (a table option followed by another action)
  was a parse error. Renaming a table whose primary key has a
  case-insensitive column and creating it again failed with `Duplicate key
  name '<table>__pk_ci'`: the hidden index enforcing the key keeps its
  name across the rename, and DROP PRIMARY KEY of the renamed table looked
  it up under the new name. Both now look it up by table
  (`Catalog.PrimaryKeyFoldIndex`), and a new one takes a free name.
- ALTER TABLE's `DEFAULT CHARSET`, `COLLATE` and `COMMENT` table options
  were accepted and ignored. They now set the table's default collation,
  which later text columns take (existing columns keep theirs, as in
  MySQL), and its comment, and ROLLBACK undoes them. A column's
  `CHARACTER SET x` without COLLATE gives it x's default collation, not
  the table's.

- **`ORDER BY x DESC LIMIT 1` returned the oldest of tied rows.** MySQL
  serves such a query through an index ending in x by scanning it
  backward, so rows tied on x come newest (highest key) first; the engine
  returned the oldest. Applications read "the latest row" this way:
  Matomo attached a visitor's actions to an older visit when two visits
  had the same second, corrupting its reports. With LIMIT, all-DESC
  ORDER BY columns that end an index and an equality on the index's
  other columns, ties now come in descending key order
  (`indexBackwardTies`); other sorts keep key order, as MySQL's filesort.
- **`LAST_INSERT_ID(expr)` did not set the last insert id.** `UPDATE seq
  SET value = LAST_INSERT_ID(value + 1)` (MySQL's sequence idiom) left the
  statement's insert id and the session's LAST_INSERT_ID() at 0, so
  Matomo gave every archive id 0. The value is now recorded per statement
  (`catalog.BindExplicitLastInsertID`).

- **A database with a keyword-named UNSIGNED column could not be opened
  again.** The implicit check of an UNSIGNED column named like a keyword
  (`order`, in Firefly III's accounts table) was stored as `order >= 0`,
  which does not parse, so the next open failed with "failed to parse
  check expression" and the data was out of reach. Stored expressions
  (CHECK, DEFAULT, ON UPDATE, generated columns) now quote such names
  (`query.QuoteIdentifier` in `exprToSQL`), and loading repairs texts
  written before (`parseStoredExpression`).

- **REPLACE deleted unrelated rows of tables with a composite primary
  key.** Each column of a composite key was taken as a key of its own, so
  `REPLACE INTO t (a, b) VALUES (1, 3)` deleted every row with `a = 1`,
  and a 100-row REPLACE kept one row (PrestaShop's installer kept 67 of
  464 permission rows). Only buffered REPLACE (disk databases) was
  affected (`replaceKeySetsLocked`).
- **An AUTO_INCREMENT column in a composite primary key stored 0.** Rows
  of such tables were never given the next value (or keyed by it); they
  now are, a value given raises the counter, and WAL replay raises it past
  the replayed rows (`compositeAutoIncrement`,
  `raiseCompositeAutoIncrementLocked`).

- **A table without a primary key refused inserts after a crash.** Its
  rows are keyed by row ids from the AUTO_INCREMENT counter, which WAL
  replay raised only for AUTO_INCREMENT primary keys: after an unclean
  shutdown every INSERT into such a table failed with "Duplicate entry
  '1' for key 'PRIMARY'" until the counter caught up with the replayed
  rows. Replay now raises it for keyless tables and INTEGER primary keys
  too (`raiseAutoIncrementToKeysLocked`).
- **mysqldump --single-transaction failed.** UNLOCK TABLES committed the
  open transaction even when the session held no LOCK TABLES locks;
  mysqldump sends it right after START TRANSACTION WITH CONSISTENT
  SNAPSHOT, so its snapshot ended and `ROLLBACK TO SAVEPOINT sp` failed
  with 1305. UNLOCK TABLES now commits only after LOCK TABLES, as in MySQL.

- **INSERT in an explicit transaction stored stale values in omitted
  columns.** Rows are built in a per-transaction scratch buffer; a column
  the INSERT left out and that has no default kept the value the previous
  INSERT of the same transaction had put in that position - of another
  table, or of the same table with another column list - instead of NULL
  (`INSERT INTO a (c1, c2, c3, id) ...; INSERT INTO b (id, x) ...` stored
  a's values in b's other columns). Autocommit statements were not
  affected. Found when Keycloak's first start failed a foreign key on a
  column it never set. `buildInsertRow` now clears the row first.

- **`SELECT t.*` of a JOIN with GROUP BY returned NULL columns.** The
  grouped join path paired the expanded select list with the statement's
  select items by position, so after `*`/`t.*` the first column was NULL
  and a later column took the value of the item that followed the star.
  WordPress lists a category's posts with `SELECT wp_posts.* ... LEFT JOIN
  wp_term_relationships ... GROUP BY wp_posts.ID`, and every post came back
  with ID NULL. Each column now uses its own expression.

- **Dumps keep index prefix lengths, DESC and the AUTO_INCREMENT
  counter.** Key part options (`KEY k (body(20))`, `(created DESC)`) were
  parsed and dropped, so SHOW CREATE TABLE, SHOW INDEX and mysqldump wrote
  `body` without its length - MySQL refuses a TEXT/BLOB key part without
  one, so such a dump did not load into MySQL. They are now kept
  (`IndexDef.ColumnOptions`, persisted) and printed in SHOW CREATE TABLE,
  SHOW INDEX / information_schema.STATISTICS (`Sub_part`, `Collation`
  'D') and CLI dumps. SHOW CREATE TABLE now writes `AUTO_INCREMENT=n`
  once rows took a value, so a restore continues the counter instead of
  reusing the ids of deleted rows. Keys are listed in MySQL's order
  (PRIMARY, UNIQUE keys over NOT NULL columns, other UNIQUE keys, other
  keys, each in creation order, FULLTEXT last; `IndexDef.Seq`) instead of
  by name, and SHOW INDEX lists FULLTEXT keys. The whole value is still
  indexed in ascending order, so a UNIQUE key with a prefix enforces
  uniqueness of whole values (MySQL: of the prefixes).

- **Aggregates inside predicates of the select list failed.** `SELECT
  COUNT(*) BETWEEN 2 AND 6`, `SUM(x) IS NULL`, `COUNT(*) IN (1, 2)` and
  `MAX(s) LIKE 'a%'` failed with "invalid use of star expression" (the
  aggregate was evaluated per row); comparisons and CASE worked.
- **Statement splitting broke dumped trigger bodies.** With
  CLIENT_MULTI_STATEMENTS the server split mysqldump's `/*!50003 CREATE*/
  ... TRIGGER ... BEGIN ...; ...; END` at its semicolons (the version
  comment hid the CREATE), and every CREATE/ALTER EVENT body.

- **A string written to a numeric primary key made the row unreachable.**
  `INSERT INTO t (id, ...) VALUES ('7', ...)` (how PHP's PDO and other
  drivers often send values) keyed the row as the text "S:7" while it held
  7: UPDATE and DELETE by the key (`WHERE id = 7` or `'7'`) changed
  nothing, REPLACE failed with a duplicate key, and 7 and '7' could both
  be inserted under one primary key. The key is now built from the value
  the column stores (`numericPrimaryKeyValue`). Rows written so before are
  reported by CHECK TABLE and moved to their key by REINDEX / REPAIR
  TABLE (`catalog_pk_rekey.go`).

- **STDDEV/VARIANCE window functions read NULL.** `STDDEV_POP(n) OVER
  (...)`, `VAR_SAMP(n) OVER (ORDER BY ...)` and the other statistical
  aggregates returned NULL for every row as window functions; they are
  computed over each row's frame (`evalWindowStatAgg`).
- **CAST(text AS JSON) accepted invalid JSON** and returned the text,
  which then went into JSON columns unchecked by the cast; it fails with
  MySQL's 3141.

- **Persisted CAST and JSON path expressions changed meaning.** A stored
  CHECK, DEFAULT or generated column wrote `CAST(x AS UNSIGNED)` as
  `CAST(x AS TEXT)` (the storage class of the type) and `col->>'$.k'` as a
  Go value dump that could not be parsed back. `exprToSQL` now writes the
  CAST type as declared (with its length and scale) and `->`/`->>`.

- **A cyclic view crashed the server.** `CREATE OR REPLACE VIEW va AS
  SELECT ... FROM vb` where vb reads va (or a view reading itself) was
  accepted, and the first SELECT recursed until the Go stack overflowed.
  As in MySQL, a view definition that reads the view, directly or through
  other views, now fails with 1146 (`viewReadsItself`).

- **A recursive procedure crashed the server.** A procedure calling
  itself, directly or through another, recursed until the Go stack
  overflowed and the process died. Recursive calls now fail with MySQL's
  1456 (max_sp_recursion_depth is 0 by default), and procedure calls nest
  at most 64 deep.

- **DROP TEMPORARY TABLE dropped permanent tables.** `DROP TEMPORARY
  TABLE t` dropped the permanent table t; it now drops temporary tables
  only and fails with 1051 otherwise.
- **Statement copies lost the JOIN of a multi-table DELETE.** A copied
  AST (every CALL runs copies of its procedure's statements) duplicated
  nodes the original shared; the catalog pairs a DELETE's JOIN tables with
  its USING list by pointer, so in a procedure `DELETE p FROM p JOIN w ON
  w.id = p.id WHERE w.n > x` deleted every row of p. `query.CloneStatement`
  now copies a shared node once.

- **Window functions in grouped queries.** ORDER BY, DISTINCT, OFFSET and
  LIMIT of a GROUP BY/aggregate query ran before its window functions, so
  `ORDER BY <window alias>` sorted NULLs and LIMIT cut the rows the
  windows saw (ROW_NUMBER over the groups numbered only the kept ones);
  with a JOIN, window functions of a grouped query were never computed and
  read NULL. Windows now run over all groups first, as in MySQL.

- **HAVING without GROUP BY or aggregates was ignored.** `SELECT s,
  CHAR_LENGTH(s) l FROM t HAVING l > 2` returned every row; MySQL filters
  the rows. Such a HAVING (aliases resolved to their expressions) now joins
  the WHERE (`havingAsRowFilter`, `catalog_having_filter.go`), for single
  tables, joins, derived tables and SELECTs without FROM.

- **Single-statement procedure bodies and routine characteristics.**
  `CREATE PROCEDURE p(x INT) UPDATE t SET v = v + x` (a body without
  BEGIN ... END) and characteristics such as DETERMINISTIC, COMMENT,
  SQL SECURITY, READS SQL DATA and LANGUAGE SQL failed to parse or
  created an empty procedure. CALL of a missing procedure now reports
  MySQL's 1305 "PROCEDURE db.p does not exist".
- **DROP CHECK by generated name; MySQL numbering of unnamed CHECKs.**
  Unnamed CHECK constraints are shown as t_chk_1, t_chk_2, ..., but
  `ALTER TABLE t DROP CHECK t_chk_1` did not find them. Named constraints
  also consumed a number, and dropping one renumbered the rest. Unnamed
  constraints are now numbered among themselves, can be dropped by those
  names, and keep their names when another is dropped, as in MySQL.
  Dropping a column a CHECK reads, and dropping a missing CHECK or
  constraint, now fail with MySQL's 3959, 3821 and 3940.
- **Expression defaults with JSON and string functions, and named
  missing-object errors.** `DEFAULT (JSON_ARRAY())`, the only way to give
  a MySQL 8 JSON column a default, made every INSERT relying on it fail
  with "unsupported function in value expression". Defaults now evaluate
  with every function a query can use without a row. UPDATE, DELETE and
  INSERT of a missing table now report MySQL's "Table 'db.t' doesn't
  exist" (1146), and DROP INDEX of a missing index "Can't DROP 'i'; check
  that column/key exists" (1091), naming the object as MySQL does.
- **Upsert row aliases with column names, and after INSERT ... SET.**
  MySQL 8.0.19's `INSERT ... VALUES (...) AS x(kk, vv) ON DUPLICATE KEY
  UPDATE v = vv` and `INSERT ... SET ... AS z ON DUPLICATE KEY UPDATE
  v = z.v` failed to parse. Both now work as in MySQL.
- **`FOR UPDATE SKIP LOCKED`, `NOWAIT` and `LIMIT` work for job queues.**
  A single-table `SELECT ... ORDER BY id LIMIT 1 FOR UPDATE` locked every
  row its WHERE matched, so the first worker locked every pending job.
  SKIP LOCKED and NOWAIT were parsed and ignored, so other workers waited
  instead of taking the next job or failing at once. As in InnoDB, LIMIT
  now bounds the rows locked, SKIP LOCKED returns the next rows nobody
  holds, and NOWAIT fails with MySQL error 3572.
- **Date and time expressions are typed as dates over the MySQL protocol,
  and DATE_ADD keeps fractional seconds.** DATE(), DATE_ADD/DATE_SUB,
  `d + INTERVAL n unit`, NOW(), TIMESTAMP(), LAST_DAY(), STR_TO_DATE(),
  TIME(), SEC_TO_TIME() and COALESCE/IFNULL/CASE over temporal values were
  declared VARCHAR. Go's driver with parseTime, Python's mysqlclient and
  similar clients therefore returned strings where MySQL returns dates.
  They are now declared DATE, DATETIME(fsp) or TIME(fsp), following the
  form of their values. DATE_ADD of a DATETIME(6) value also dropped its
  microseconds.
- **GROUP_CONCAT with several expressions.** MySQL's
  `GROUP_CONCAT(id, ':', name ORDER BY id SEPARATOR ';')` failed to parse
  ("expected ), got ORDER"). The expressions are now concatenated per row,
  and a row with a NULL among them is skipped, as in MySQL. The
  two-argument form without ORDER BY or SEPARATOR keeps its SQLite meaning
  (`GROUP_CONCAT(x, separator)`).
- **Quadratic `IN (SELECT ...)` and repeated UPDATEs inside a
  transaction.** Inside a transaction, `col IN (SELECT ...)` added every
  key the transaction had written to its candidates, so a statement cost
  O(rows written). It now looks up the subquery's values like an IN list.
  A row updated again also re-listed its index entry, so lookups' candidate
  lists grew with the number of updates. Measured on 800 IN-subquery
  statements while writing 8,000 rows in one transaction: SELECTs went
  from 4.8 s to 0.16 s, UPDATEs from 15 s to 1.8 s.
- **String literals compare under the default collation.** With a
  case-insensitive default collation (`-default-collation`), `'a' = 'A'`
  and `'abc' LIKE 'ABC'` were false because literals compared byte-wise.
  As with MySQL's connection collation, two literals or bound values now
  compare under the default. A column involved still decides.
- **ENUM values in number contexts, and binary collations in mixed
  comparisons.** An ENUM value in arithmetic or compared with a number
  used its text: `st + 0` was 0 and `st = 2` matched nothing. Writing a
  number to an ENUM column was refused. As in MySQL, the value is now its
  position, and a number written to the column stores the value at that
  position. A comparison of a utf8mb4_bin column with a case-insensitive
  column folded; the binary collation now wins, in WHERE and in joins.
- **Missing NOT NULL values report MySQL's 1364, and refused rows keep
  AUTO_INCREMENT ids.** An INSERT that left out a NOT NULL column without
  a default failed with 1048 "Column 'c' cannot be null"; MySQL reports
  1364 "Field 'c' doesn't have a default value", which clients and ORMs
  tell apart. A row refused by NOT NULL, type, size or CHECK validation
  also consumed an AUTO_INCREMENT value, so the next row skipped an id.
  The value is now given back. Duplicate keys and foreign key failures
  still consume it, as in InnoDB.
- **SUM/AVG of strings and arithmetic on JSON values follow MySQL.**
  SUM and AVG skipped strings that are not numbers and booleans, so
  SUM('3x') was 0 and AVG divided by too few rows. They now read the
  string's leading number (0 when there is none) and TRUE as 1, as MySQL
  does. `j->'$.flag' + 0` failed with "cannot add non-numeric values" for
  JSON true/false, null, arrays and objects; these values are now 1, 0
  and 0.
- **Numbers written to CHAR/VARCHAR/TEXT columns are stored as text.** The
  column kept the number itself. Since numbers and numeric strings compare
  as numbers, `s = '01'` matched a stored 1, ORDER BY s sorted those rows
  numerically, MIN/MAX compared them as numbers, and VARCHAR(n) did not
  count their characters. The value is now stored as its text, as in MySQL
  (primary keys included, so `code = '1'` finds a row inserted as 1). Rows
  written before this change keep their stored numbers.
- **DISTINCT of joins and grouped queries, and GROUP_CONCAT, fold
  case-insensitive values.** Over case-insensitive columns SELECT DISTINCT
  kept 'X' and 'x' apart when the query had a join or GROUP BY,
  GROUP_CONCAT(DISTINCT s) listed both 'A' and 'a', and GROUP_CONCAT's
  ORDER BY sorted upper case first. These now compare folded, keeping the
  first value met, as in MySQL.
- **`x IN (SELECT ...)` compares under the collation.** Over a
  case-insensitive column `s IN (SELECT 'A')` missed 'a' and `NOT IN`
  kept it. Values now compare folded when the collations call for it, as
  in MySQL: an explicit COLLATE decides; otherwise a declared binary
  subquery column wins, and else the column's collation applies.
- **Window functions compare under the columns' collation.** Over
  case-insensitive columns, PARTITION BY split 'x' from 'X', a window ORDER
  BY made 'a' and 'A' different RANK/DENSE_RANK steps, and MIN/MAX OVER
  returned the byte-wise extreme. Window functions now fold these values
  as MySQL does, in single-table, grouped and joined queries.
- **UNION, INTERSECT and EXCEPT compare under the columns' collation.**
  Over case-insensitive columns 'Apple' and 'APPLE' were distinct rows,
  so UNION returned both, INTERSECT missed matches, EXCEPT kept rows the
  other side had, and the set operation's ORDER BY sorted upper case
  first. Rows now compare and sort folded, as in MySQL (the first row met
  is kept), at the top level and in derived tables and CTEs.
- **DATETIME columns store and compare dates as MySQL does.** A date
  written to a DATETIME or TIMESTAMP column was stored as given
  (`'2024-01-31'`, `'2024-2-1 5:6:7'`); MySQL stores `'2024-01-31
  00:00:00'`. Values are now normalized on write, and comparing a date with
  a date-time treats the date as midnight (`d = '2024-01-31'`, `d <=
  '2024-01-31'`, DATETIME = DATE joins), through index lookups and ranges
  too, so rows match whether written as a date or a date-time, including
  rows stored before this change.

- **Column and table comments are kept.** `COMMENT 'text'` on a column
  and the `COMMENT='text'` table option were parsed and dropped, so
  SHOW CREATE TABLE, SHOW FULL COLUMNS, information_schema and every dump
  lost them. They are now stored (also through ADD COLUMN and
  MODIFY/CHANGE) and reported. SHOW CREATE TABLE also matches MySQL in
  quoting numeric defaults (`DEFAULT '0'`, DECIMAL ones at their scale),
  writing CURRENT_TIMESTAMP without parentheses, spelling out `NULL` for a
  nullable TIMESTAMP and keeping an explicit `ON UPDATE RESTRICT`.

- **Views over joins resolve their columns.** A query on a simple view
  over a join (`CREATE VIEW v_item AS SELECT i.id, i.price, c.name FROM
  item i JOIN cat c ON ...`) failed with "ambiguous column name: id" when
  its WHERE or ORDER BY named `id`, and `FROM v_item v ... v.id` returned
  no rows. The outer query's references to the view's columns are now
  rewritten to the view's own column expressions.

- **Aggregates over no rows keep their constant columns.** An aggregate
  query without GROUP BY returns one row even when nothing matches, but its
  non-aggregate items were NULL there, constants included: `SELECT 'q', 8,
  COUNT(*) FROM o WHERE ...` returned NULL, NULL, 0, and an INSERT ...
  SELECT of it stored the NULLs. They are now evaluated with every column
  NULL, as in MySQL ('q', 8, 0; a column reference stays NULL), for
  single-table, joined and derived-table queries.

- **Procedure parameters work inside subqueries.** A stored procedure's
  parameters and variables were substituted only in the top-level WHERE,
  SET and VALUES of its statements; inside a subquery, a derived table, a
  JOIN condition or an INSERT ... SELECT they stayed column references, so
  `CALL` failed with "column not found" (or, where a column had the same
  name, read the column). They are now substituted everywhere, are
  case-insensitive, and take precedence over a column of the same name, as
  in MySQL. Integer values keep full precision.

- **Trigger subqueries read NEW and OLD.** `NEW.col`/`OLD.col` inside a
  subquery of a trigger statement (scalar, EXISTS, IN, INSERT ... SELECT)
  were not replaced by the row's values; they matched the subquery's own
  column of that name, so `(SELECT COUNT(*) FROM o WHERE o.cid = NEW.cid)`
  counted every row of `o`, and triggers maintaining counters or totals
  wrote wrong values. They now read the triggering row, as in MySQL.

- **A row refused by a unique index no longer leaves another index's
  entry behind.** On the direct write path (in-memory databases) an
  INSERT refused by its second unique index kept the entry it had
  already put in the first, because entries were tracked for cleanup
  only inside transactions; that value was then refused for good. INSERT
  IGNORE skipping such a row leaked the same way.

- **A transaction's INSERTs no longer use quadratic memory.** Buffered
  rows are encoded into a per-transaction arena; when it was full it was
  copied whole into a new buffer with room for one more row, and every
  buffered row kept its copy alive. n INSERTs in one transaction (or one
  multi-row `INSERT ... VALUES`, as mysqldump and ORM bulk inserts send)
  therefore held O(n^2) bytes: 5,000 small rows allocated 969 MB and
  20,000 ran a 3 GB process out of memory. The arena now grows in 64 KiB
  blocks (5,000 rows: 33 MB), each row's slice is capped at its length,
  and the pooled transaction state no longer keeps an oversized arena.

- A statement that failed inside a transaction (a trigger error on its second row, a constraint) dropped its rows from the transaction but left them in the transaction manager's write set, which COMMIT writes to the WAL: after a crash, recovery replayed the rows of the failed statement (an `UPDATE f SET v = 10` refused by its AFTER trigger came back as `v = 10` for every row). The write set now matches the transaction's buffered writes after a failed statement.
- A `Tx` whose transaction had ended without Commit or Rollback ran its later statements outside any transaction, each committed on its own.
- A failed WAL fsync now fails the log for good (`storage.ErrWALFailed`): every later append, sync, checkpoint and clean close refuses, and the database has to be reopened, which recovers from what is on disk. The records used to stay in the buffer and the next fsync could "succeed" after the kernel had dropped the failed pages, acknowledging commits whose log was lost. A commit whose fsync fails after it was applied returns `catalog.ErrCommitNotDurable` and is not rolled back. A rollback no longer stops when its WAL rollback record cannot be written (the record is advisory); it returned early and left the transaction open, so every later BEGIN on the connection failed with "transaction already in progress".
- The server could freeze under concurrent commits, column DDL (ALTER TABLE ADD/DROP COLUMN) and autovacuum, CHECK TABLE or REINDEX. A commit took its commit locks and then waited for the statement lock that column DDL holds while it waits for the catalog lock, which VACUUM (since autovacuum counts committed deletes, it runs on busy tables), CHECK TABLE and REINDEX held while waiting for a commit lock. A commit now takes the statement lock before its commit locks, and VACUUM no longer holds the catalog lock while it deletes. Found by the DDL and trigger stress workloads.
- `START TRANSACTION WITH CONSISTENT SNAPSHOT` provides a snapshot, so `mysqldump --single-transaction` (and any reader using it) sees every table as of one moment. It was accepted without one: each SELECT read committed data, and dumps taken while two tables were written in one transaction did not add up (three of three dumps were off under four writers; five of five consistent now). Tables keep a version history only while a snapshot is open (`pkg/btree/snapshot.go`); the transaction's SELECTs read as of its start, while its writes, locking reads (`FOR UPDATE`) and COMMIT validation use current rows, as in InnoDB.
- A read disturbed by commits (a join or subquery over busy tables) runs once more on a snapshot of its tables instead of being rerun up to three times and then run with every write excluded.
- A long read of a busy table no longer stops every write. To keep each SELECT consistent, a read during which a commit was applied to its tables ran again, and after three tries ran with every write excluded; a report over a million rows while the application wrote 300 rows a second ran four times (9.4 s instead of 2.3 s) and held every write for 2.3 s. A SELECT of one table now copies the table's rows while no commit is applied to it (commits to that table wait for the copy, not the query) and runs once on the copy: 2.2 s under the same load, writes waiting at most 0.16 s.
- A buffered INSERT (every INSERT on a disk database) ran its BEFORE/AFTER triggers without the catalog lock, so the trigger's statements read the catalog's table and tree maps while DDL rewrote them: RENAME TABLE of any table during an INSERT that fires a trigger was a concurrent map read and write, which crashes the server process. Trigger bodies now run under the catalog's shared lock, as the buffered UPDATE's already did (`executeTriggersListLocking`), and the duplicate-key check of buffered writes no longer reads the table map. Found with the DDL and trigger stress workloads running together under the race detector.
- Checkpoints no longer stop writes while they flush. A checkpoint held the engine's flush lock for the whole tree flush, so every commit waited 4 to 9 s per 2 million rows, every few minutes (and whenever the WAL passed 256 MiB). The lock is now held only to mark the log's end (`WAL.Mark`); the trees are flushed while commits go on, and `WAL.CheckpointBefore` drops only the records before the mark, keeping the rest (written to `<wal>.tail`, synced and renamed over the log). Replay is idempotent, so records the flush already caught are harmless. Measured at 2M rows: 3,240 writes completed during a 4.7 s checkpoint, the longest waiting 255 ms.
- A tree flush serializes each shard under its own read lock instead of first copying every entry into one map, halving checkpoint time (8.9 s to 4.6 s at 2M rows) and its peak memory.
- Tables past about 256 MB stopped working: trees had a 256 MB default
  memory limit, and past it every write evicted a value, which first
  rewrote the whole tree, so each COMMIT flushed the table (inserts stalled
  at about 1.2 million rows) and each read of an evicted row decoded the
  whole tree from its pages. Eviction never bounded memory either, since
  flushes load evicted values back. Trees now default to no limit
  (`btree.DefaultMemoryLimit` 0) and keep LRU lists only when a limit is
  set, which also cuts a loaded table's memory by about 28% (1M rows: 692
  to 496 MB) and removes a lock from every read. 2 million rows insert in
  40 s.
- The MySQL server closed connections after 5 idle minutes while
  `@@wait_timeout` reported 28800, so connections an application's pool kept
  idle (Go's database/sql, HikariCP, mysql2) failed with "connection
  closed" after a quiet period. The idle limit is now MySQL's wait_timeout,
  8 hours by default (`-mysql-wait-timeout`, `[mysql] wait_timeout`,
  `MySQLServer.SetWaitTimeout`), and `@@wait_timeout` /
  `@@interactive_timeout` report the configured value.
- Autovacuum never ran on disk databases, so deleted rows stayed in
  memory and in the data file for good (a table with 2,000 live rows held
  31,000 entries after 15 minutes of churn, and the server's memory grew
  without bound). Only the direct DELETE path counted dead tuples, and a
  disk database commits every DELETE through a transaction; commits now
  count the tombstones they write (`noteCommittedTombstones`), an open
  recounts them (`Catalog.CountDeadTuples`), and the dead-tuple ratio is
  taken against the trees' key counts. VACUUM holds the catalog lock
  shared, so statements keep running while a large table is vacuumed.
- EXPLAIN reports the access path the read paths take
  (`Catalog.TableAccess`, `Catalog.JoinAccess`): an index or primary-key
  lookup with its candidate count, a join's index lookups, or a scan with
  the table's row count. It asked the optimizer package, which execution
  does not use, and printed "Seq Scan" with a guessed 1,000 rows for
  queries served by an index. `information_schema.TABLES.TABLE_ROWS` is
  filled (an estimate, like InnoDB's) instead of NULL.
- **Foreign keys could be violated by concurrent transactions.** A
  transaction inserting a child of a parent another transaction deleted
  committed a child row without its parent, whichever committed first.
  A buffered child write now adds its parent row to the read set, and a
  parent delete or key change looks for new children at COMMIT; the losing
  transaction fails with a conflict (`catalog_fk_commit.go`).
- **ROLLBACK TO SAVEPOINT lost concurrent updates.** It dropped from the
  read set every key a rolled-back statement wrote, also keys an earlier
  statement had read and written, so `UPDATE c SET n = n + 1; SAVEPOINT s;
  ...; ROLLBACK TO SAVEPOINT s; COMMIT` lost increments (153 of 240 in a
  test). Only reads made after the savepoint are dropped now.
- **Duplicate AUTO_INCREMENT keys under concurrent transactions.** A
  rollback (of a transaction, a savepoint or a failed statement) set the
  table's counter back, and values other transactions had taken meanwhile
  were handed out again: inserts failed with duplicate primary keys
  (thousands in a 15-second stress run). AUTO_INCREMENT values are no
  longer given back; a rollback leaves a gap, as in MySQL.
- The trigger recursion limit was one catalog-wide counter that
  concurrent statements raced on (and whose triggers added up); the depth
  now travels with each statement.
- Arithmetic on a string that is not a number uses the number it starts
  with, as MySQL does (`'12abc' + 1` is 13, `'abc' + 0` is 0); it failed
  with "cannot add non-numeric values". Date- and time-shaped strings
  still fail (MySQL's result depends on whether the value is a DATE
  column), and INTEGER columns still refuse non-numbers.
- ORDER BY an ENUM column sorts by the value's position in the declaration,
  as in MySQL (`ENUM('pending','active','done')`: pending, active, done),
  in single-table and grouped queries; it sorted alphabetically
  (`catalog_enum.go`). Joins still sort ENUM values as strings.
- CHECK violations reach MySQL clients as `Check constraint 'name' is
  violated.` (3819, with the generated `t_chk_N` name SHOW CREATE TABLE
  prints; `catalog.CheckError`), and a value given for a generated column
  as MySQL's 3105 text.
- Foreign key errors reach MySQL clients in MySQL's wording (1451/1452:
  "Cannot add or update a child row: a foreign key constraint fails
  (`db`.`child`, CONSTRAINT `fk` FOREIGN KEY (`col`) REFERENCES `parent`
  (`id`) ON DELETE CASCADE)"), which ORMs parse for the field name; the
  engine's errors carry it as `catalog.ForeignKeyError`.
- **A SELECT no longer sees part of a commit** (fractured reads, ROUND-3
  T4). With transfers committing concurrently, 0.15% (disk) to 26%
  (in-memory) of `SELECT SUM(bal)` queries over a constant total returned
  a wrong total. Writers mark the tables they are applying to, and a read
  whose tables were written meanwhile runs again (after three tries, with
  writes excluded). Point-read throughput is unchanged within noise.
- **Silent data loss when a column layout changed under an open
  transaction.** A row buffered as (id, b, c) and committed after another
  connection's `ALTER TABLE ... DROP COLUMN b` was stored in the old
  layout, so its later values shifted (`'c2'` read back as NULL). Column
  DDL (ADD/DROP/MODIFY/CHANGE/MOVE, primary key changes) now counts as a
  schema change like CREATE INDEX: such a COMMIT fails with a retryable
  conflict. DML statements hold `forUpdateMu` shared and the DDL holds it
  exclusively, which also ends the data races of statements reading table
  definitions without the catalog lock.
- **Index corruption under concurrent CREATE INDEX.** A transaction's
  buffered writes carry the index updates of the indexes that existed when
  they were buffered; an index created before its COMMIT never got the
  transaction's rows (CHECK TABLE: entries missing, entries without a
  matching row), so lookups through it returned wrong rows. Such a COMMIT
  now fails with a retryable conflict (autocommit statements retry), and
  CREATE INDEX excludes commits while it builds (`schemaChangedSince`).
- Three data races found with a race-enabled server under DML+DDL load:
  a lock-free scan read the catalog's tree map while DDL wrote it (the
  server died with "concurrent map read and map write"); the DDL guard
  read other transactions' pending-write slices, which commits clear
  without the catalog lock; DROP COLUMN shifted the column slice in place
  under ANALYZE's lock-free scan (it now builds a new slice).
- **The server could freeze for good.** The auto-vacuum job (every minute)
  read-locked the catalog twice (`ListTablesNeedingVacuum` ->
  `GetDeadTupleRatio` -> `GetTable`); a DDL statement queued for the write
  lock in between made both wait forever, and every later statement queued
  behind them. A primary-key change in a transaction's UPDATE had the same
  recursive read lock (`bufferUpdateEntry`). Both are gone, and the vacuum
  statistics take `c.mu` before `vacuumMu`, like the write paths.
- Result column types on the MySQL protocol: INT/SMALLINT/TINYINT UNSIGNED
  columns are sent as LONG/SHORT/TINY with the UNSIGNED flag (as BIGINT,
  mysql2 returned the INT UNSIGNED value 7 as the string "7"); MIN/MAX of a
  column have the column's type and `CAST(x AS DATE|DATETIME|TIME)` its
  target type (they reached clients as strings).
- DROP TABLE of a missing table reports MySQL's error 1051 ("Unknown
  table"), not 1146; the error still matches `catalog.ErrTableNotFound`.
- TRUNCATE of a table another table's foreign key references is refused
  with MySQL's error 1701 unless FOREIGN_KEY_CHECKS=0; it ran as a DELETE
  and went ahead whenever no child row existed.
- Dropping or renaming (RENAME COLUMN, CHANGE) a column that a generated
  column reads is refused with MySQL's error 3108; it succeeded and left
  the expression naming a missing column, so every later write to the
  table failed (`ensureColumnNotUsedByGenerated`).
- RENAME TABLE of a partitioned table left its partitions' trees under the
  old name: the table read as empty and INSERT failed with "partition tree
  ... not found" until the database was reopened
  (`renamePartitionTreesLocked`, which also moves the autovacuum tuple
  counters).
- A database could become impossible to open: DROP TABLE (and DROP VIEW)
  left the object's triggers in the catalog, and the next open failed with
  "trigger ... references missing table or view". DROP now drops the
  triggers, as MySQL does, and loading skips (with a warning) a trigger
  whose table is missing, so databases already in that state open again.
- RENAME TABLE left the table's triggers and row-level security under the
  old name: triggers stopped firing (and the next open failed), and **every
  user could read every row of the renamed table**. Both now follow the
  rename (`renameTriggerTableLocked`, `renameRLSTableLocked`), and
  ROLLBACK moves them back.
- NOT NULL violations reach MySQL clients as `Column 'c' cannot be null`
  (error 1048, MySQL's wording; `mysqlNotNullMessage`).
- A BEFORE UPDATE trigger runs before the row's NOT NULL, type and CHECK
  constraints are checked, as in MySQL, so `SET NEW.qty = GREATEST(NEW.qty,
  0)` can repair a row; the UPDATE used to fail first. `INSERT IGNORE` skips
  a row that fails a CHECK or FOREIGN KEY constraint (it failed the
  statement), as it skips duplicate keys.
- Columns read through a derived table or a CTE keep their declared types
  on the MySQL protocol: `SELECT s FROM (SELECT SUM(price) s FROM t) x`
  sends `30.50`, not `30.5`, and dates and JSON keep their types
  (`declaredResultTypesWith`, `derivedResultSource`, `cteResultSources`).
- `HOUR`, `MINUTE` and `SECOND` read TIME values: `HOUR('-01:00:00')` is 1
  and `HOUR('100:20:30')` is 100 (both were NULL).
- A DECIMAL converted to text keeps its scale, as in MySQL:
  `CONCAT('v=', price)` for a DECIMAL(8,3) of 1.5 is `v=1.500` (was
  `v=1.5`), likewise `CONCAT_WS`, `CAST(... AS CHAR)` and `+ - * /` over
  DECIMAL operands (`query.DecimalText`). `CEILING`/`FLOOR` no longer
  return `-0`.
- DECIMAL arithmetic is exact for values float64 can hold: `0.1 + 0.2 = 0.3`
  is true, `WHERE price * qty = total` finds its rows, and SUM/AVG of
  3,000 prices of 0.10 are 300 and 0.1 (they were 299.99999999999... and
  0.09999999999999991). `+`, `-`, `*` and SUM round a float result to the
  decimals of their operands and AVG divides the sum in 10^-scale units
  (`catalog_decimal_round.go`); values with more than 15 decimals (computed
  DOUBLEs) are left alone.
- Integer `+`, `-` and `*` whose result does not fit BIGINT fail with
  MySQL's error 1690 ("BIGINT value is out of range"); they returned an
  inexact float (`9223372036854775807 + 1` = 9223372036854776000). DOUBLE
  operands still overflow into floats. An invalid ENUM value now fails with
  1265 ("Data truncated for column") and a negative UNSIGNED value with
  1264, not as a CHECK constraint (3819).
- `JSON_OBJECT`, `JSON_ARRAY`, `JSON_ARRAYAGG` and `JSON_OBJECTAGG` wrote
  `{}` in place of a text column's value whenever the row came from a table
  scan (the scan's `StringBox` had no JSON encoding), so
  `SELECT JSON_OBJECT('name', name) FROM t` lost every name. JSON-typed
  arguments (JSON columns, nested JSON functions, `CAST(... AS JSON)`) are
  now embedded as JSON rather than as strings, as in MySQL.
- REPLACE reports MySQL's affected-row count: deleted plus inserted rows,
  so a replaced row counts 2 (it counted only the inserted row). The direct
  path counts the rows it evicts per goroutine (`countReplaceEvictions`).
- `GROUP_CONCAT(DISTINCT x)` without ORDER BY lists its values in ascending
  order, as MySQL's sorted set does (it used scan order).
- DATETIME(n)/TIMESTAMP(n) values are stored with exactly n fractional digits, rounded, as MySQL stores them (`'00.5'` in a DATETIME(3) reads `00.500`; a DATETIME rounds the fraction away). `FROM_UNIXTIME` uses UTC like `UNIX_TIMESTAMP` and `@@system_time_zone` (it used the host's local zone, so the two did not round-trip). Float arithmetic that overflows is MySQL's error 1690 instead of an infinity. Added `MICROSECOND()`, `WEEKOFYEAR()`, `OCTET_LENGTH()`.
- JSON over the MySQL protocol is printed in MySQL's canonical form: `{"a": [1, 2], "zz": 1}` (separators with spaces, keys ordered by length then bytes, unicode and `/` unescaped). JSON columns went out as stored and JSON function results as Go printed them; `JSON_EXTRACT`/`->` results are typed JSON, so a string comes out quoted (`"x"`), as from MySQL.
- DECIMAL results over the MySQL protocol: expressions with a DECIMAL operand (a column or a literal such as `0.1`), division, `SUM`, `AVG`, `MIN`/`MAX`, `ROUND(x, n)`, `COALESCE`, window aggregates and scalar subqueries are sent as DECIMAL with MySQL's scale, so `0.1 + 0.2` is `0.3` (it was `0.30000000000000004`), `SUM(price)` `30.50`, `7 / 2` `3.5000`. Values are still floats internally (DECIMAL is not exact arithmetic); the scale removes the float noise from what clients receive.
- MySQL clients that do not set `CLIENT_FOUND_ROWS` (the mysql CLI, go-sql-driver by default) now get an UPDATE's changed rows as its affected rows and from `ROW_COUNT()`, as from MySQL (an UPDATE that sets values to themselves affects 0); clients that set it keep matched rows. UPDATE results carry MySQL's `Rows matched: m  Changed: c  Warnings: 0` info, from which mysql2 reads `changedRows`. The embedded API's `Result.RowsAffected` is unchanged; `Result.ChangedRows()` reports changed rows.
- Schema introspection matches MySQL 8.4: `CURRENT_TIMESTAMP` defaults (and `NOW()`) are reported as `CURRENT_TIMESTAMP[(n)]` with EXTRA `DEFAULT_GENERATED` (they read `CURRENT_TIMESTAMP()`), DECIMAL defaults carry their scale (`1.50`), and `SHOW INDEX` returns MySQL's 15 columns (Collation, Cardinality, Sub_part, Packed, Comment, Index_comment, Visible, Expression were missing).
- `TRUNCATE TABLE` now restarts AUTO_INCREMENT (it continued from the old counter). `INSERT ... ON DUPLICATE KEY UPDATE` reports 2 affected rows for a row it updates, as MySQL does (ON CONFLICT keeps 1). Duplicate-key errors carry the value and are sent to MySQL clients as `Duplicate entry 'v' for key 'k'` (clients such as Prisma read the key from it).
- `ROUND(x, d)` rounds the decimal value, as MySQL does for DECIMAL: `ROUND(1.005, 2)` returned 1 (the float 1.00499...), now 1.01; prices in DECIMAL columns were rounded down.
- NULLs now sort first in ascending and last in descending order, as in MySQL (and SQLite); they sorted last ASC / first DESC (PostgreSQL's order), so MySQL clients paging with `ORDER BY col LIMIT n` got different rows than from MySQL. `NULLS FIRST` / `NULLS LAST` still override it.
- Wrong results over derived results with case-insensitive columns: derived tables, grouped views, UNIONs and materialized CTEs lost the columns' collations, so `WHERE name = 'ALICE'` found no `'Alice'` there (it does on the base table and in MySQL), and DISTINCT / COUNT(DISTINCT) counted case variants separately. Result columns now keep the collation of the column (or COLLATE clause, or LOWER/CONCAT/COALESCE/... argument) they come from.
- Booleans in string contexts are MySQL's `1`/`0`: `CONCAT(1=1)`, `CAST(TRUE AS CHAR)`, `GROUP_CONCAT(x > 1)`, `UPPER(1=1)` returned `true`/`false`, and a text column stored `TRUE` as a boolean (it now stores 1, like an inserted 1, so the two group together). JSON functions keep `true`.
- BOOLEAN columns stored `TRUE` as a boolean and `1` as an integer, so GROUP BY and DISTINCT reported them as different values and an indexed `WHERE f = TRUE` missed rows written as 1. BOOLEAN is now MySQL's TINYINT(1): values are stored as integers (range -128..127), and boolean index keys equal the integer ones. The embedded API still scans such values into `bool`. Existing databases: run `UPDATE t SET f = f + 0` and `REINDEX t` for BOOLEAN columns written before this change.
- `ALTER TABLE ... ADD COLUMN c ... NOT NULL` without a DEFAULT stored NULL in every existing row of the NOT NULL column; rows now get MySQL's implicit default (0, '', zero date/time, JSON null), and a new `AUTO_INCREMENT` column numbers them. `ADD COLUMN ... PRIMARY KEY` flagged the column without making it the key; it now becomes the table's primary key (the column is removed again if its values are not unique). `MODIFY`/`CHANGE ... PRIMARY KEY` now adds the key instead of failing; a second key is refused ("multiple primary key defined"). The duplicate-key error of ADD PRIMARY KEY shows the value, not the internal key.
- `ALTER TABLE ... DROP PRIMARY KEY` is refused with MySQL error 1553 ("needed in a foreign key constraint") while a foreign key on or to the table has no other index; it used to drop the key and leave the constraint to scan.
- Binary data was corrupted by a `mysqldump --hex-blob` restore and garbled by drivers. `0x...` literals were read as numbers, so `INSERT ... VALUES (0x0102FF)` into a BLOB stored the number 66303 (and literals over 8 bytes failed to parse). Hexadecimal and bit-value literals (`0x41`, `x'41'`, `b'1000001'`) are binary strings now; arithmetic, numeric columns (including INSERT/UPDATE values, defaults and primary keys), comparisons with numbers and numeric CASTs read them as unsigned numbers, as in MySQL. BLOB, BINARY and VARBINARY result columns were declared to MySQL clients as UTF-8 text, so drivers decoded their bytes as text and `--hex-blob` quoted them as strings instead of writing `0x...`; they are sent with the binary character set now. A `--hex-blob` dump of a server restores byte for byte.
- Doctrine (ORM 3 / DBAL 4: SchemaTool create and an empty update diff, DQL with fetch joins and HAVING, the paginator, JSON/DECIMAL/BLOB/datetime values, optimistic locking, cascades) saw no tables: its table introspection selects `t.AUTO_INCREMENT`, and a keyword after a qualifier's dot did not parse (MySQL accepts any word there), and it joins `information_schema.TABLES` with `COLLATION_CHARACTER_SET_APPLICABILITY`, which did not exist. Hibernate 6 could not determine its dialect because Connector/J's metadata reads `INFORMATION_SCHEMA.KEYWORDS`. Both tables are served now (KEYWORDS lists the words the parser reserves), and `COLLATIONS` lists every collation a table or column declares (it listed utf8mb4_bin twice, once with utf8mb4_general_ci's id, and nothing else, so a join with it dropped tables). Checked with Hibernate 6.4 (hbm2ddl create, validate and an update that changes nothing; JPQL, criteria, element collections, TABLE id generation, versioning, bulk updates).
- Entity Framework Core (Pomelo 8: EnsureDeleted/EnsureCreated, Include, LINQ grouping, paging and correlated counts, FromSqlRaw, ExecuteUpdate/ExecuteDelete including joined updates, savepoints, cascades) failed at three points. Aggregates inside an expression over a derived table, a view evaluated as a derived table or a materialized CTE returned NULL (`COALESCE(SUM(x), 0.0)`, how EF writes Sum, was treated as if COALESCE were the aggregate) or failed with "unknown function: SUM" without GROUP BY; HAVING and ORDER BY there saw only the SELECT list (`HAVING SUM(x) > 5` matched nothing) and their errors were dropped. They are computed per group now. `TIMESTAMP(expr [, time])`, which EF uses for every DateTime value, is implemented with MySQL's fractional-second digits. `DROP DATABASE` and `ALTER DATABASE` did not parse (see Added).
- Java applications could not connect: MySQL Connector/J reads the handshake scramble as an ASCII string, and the server's random scramble bytes above 127 became `?`, so every login failed with "Access denied" (a 0 byte could also cut the scramble short for any client). Scrambles now use bytes 1..127 without `$`, as MySQL's. Connector/J's client-side prepared statements send BLOB parameters as `x'0102ff'`, which did not parse: hexadecimal (`x'..'`, `X'..'`) and bit-value (`b'..'`) string literals are supported. Checked with Connector/J 9.1 (DatabaseMetaData, generated keys, batches with and without rewriteBatchedStatements, server-side prepared statements, DECIMAL/DATETIME(3)/DATE/BLOB/BOOLEAN values, savepoints, streaming results).
- Rails (ActiveRecord 7.2 with the mysql2 adapter: migrations with rename/change column, introspection, includes, joins with group, upsert_all/insert_all, transactions, cascading destroy, find_each) failed in its foreign-key introspection: MySQL accepts a string as a column alias (`... AS 'to_table'`), the parser did not. String aliases (`AS 'x'`, `AS "x"`, `expr 'x'`) and adjacent string literals (`'a' 'b'` is `'ab'`) are accepted now.
- `ALTER TABLE ... RENAME COLUMN` renamed, in place, an index's column list and the CHECK expressions it shared with the cached CREATE INDEX / CREATE TABLE statement, so running the same DDL again after DROP TABLE (re-running migrations, as Laravel's test suites do) created an index on the renamed column ("column not found") or a CHECK naming it, which then rejected every INSERT. Found with Laravel's Eloquent and schema builder (migrations twice, introspection, ALTER, relations, soft deletes, upserts, chunking), which now pass.
- TypeORM (checked with TypeORM 0.3: synchronize twice, relations, query builder, transactions, upserts) failed: the columns of a joined derived table that is a UNION were not resolved, so its `d.col` items vanished from the result and the next column took their values (TypeORM's foreign-key introspection then recreated every foreign key on each start); a derived table named like an existing table resolved its columns from the table while reading the derived rows; and an unknown qualified column in a join was dropped silently, which now fails like any unknown column. INT, SMALLINT and TINYINT columns are sent with their own types (they were all BIGINT), so clients that read BIGINT as strings (mysql2's bigNumberStrings, TypeORM's default) get numbers; a value beyond the type's range still makes the column BIGINT.
- Prisma (checked end to end with Prisma 5: `db push`, `db pull`, `migrate diff` and the client) could not write: it qualifies tables with the database (`INSERT INTO \`app\`.\`User\``), and the MySQL server's prepared-statement check parsed with `ParseStrict`, which skipped the preprocessing that drops schema qualifiers. Its index introspection orders information_schema rows with `ORDER BY BINARY table_name, ...`; expression ORDER BY items over a derived table, view or information_schema were skipped silently, so index columns were attached to the wrong index. They are evaluated per row now.
- Crash recovery diverged from a clean shutdown (found by a new differential test that compares the two): the AUTO_INCREMENT counter lagged the rows the WAL replayed, so the next INSERT failed with a duplicate key; rows written before `ALTER TABLE ... DROP COLUMN` were replayed in the old column layout and read back wrong; the rows of a dropped table came back in a new table created with the same name; and materialized views (also triggers, procedures, policies, collections and full-text and vector indexes) created since the last checkpoint were lost. DDL now persists every catalog object and truncates the WAL behind the flushed image, and replay raises AUTO_INCREMENT counters past the largest key.
- Partitioned tables lost data. Every committed write to a partitioned table was lost in a crash (WAL replay split `table:partition:key` at the first colon and wrote the rows into the table's unused main tree); a DELETE rolled back inside a transaction lost its rows (the undo restored them into the same unused tree); and a multi-row INSERT put every row into the first row's partition. Rows now go to their own partition, replay routes records to partition trees, and undo uses the row's tree. Writes applied before COMMIT (partitioned DELETE, foreign-key actions) also log a commit record under their own transaction ID: in an autocommit statement it differed from the transaction manager's, so recovery dropped them. A DELETE on a partitioned table was applied to the partition trees at once (unlike every other write, buffered until COMMIT), so a checkpoint during the transaction made an uncommitted delete durable; it is buffered now.
- Multi-table DELETE and UPDATE (`DELETE t FROM t JOIN ...`, `DELETE FROM t USING ...`, `UPDATE t JOIN ... SET`) were wrong in several ways: every ON condition was folded into WHERE, so `DELETE o FROM o LEFT JOIN c ON ... WHERE c.id IS NULL` (removing orphans) deleted nothing; rows the transaction had inserted or updated were not deleted or updated; a joined DELETE wrote the table directly, so ROLLBACK did not bring the rows back (data loss); rows of tables with a composite primary key were never deleted or updated; and a joined UPDATE skipped UNIQUE and CHECK validation. The join now only finds the target rows, which the single-table DELETE/UPDATE paths change. A plain DELETE whose write failed also left the row's index entries removed (its rollback stopped before rebuilding them).
- `x IN (SELECT ...)` over a column without an index compared x with every value of the subquery for every outer row: 7 s for 50,000 rows against 25,000 values (MySQL answers it in milliseconds). An uncorrelated subquery's values are now indexed once per statement (110 ms), each candidate still confirmed with the usual comparison so mixed types compare as before.
- Backups taken with mysqldump from a running server were inconsistent: `LOCK TABLES ... READ` (mysqldump's default mode) was accepted and ignored, so with a transfer between two tables running, the dumped totals did not add up (200,012 instead of 200,000), and `FLUSH TABLES` did not parse, so `mysqldump --lock-all-tables` and `--source-data` failed. Table locks now hold back other sessions' writes (statements and COMMITs) to the locked tables until UNLOCK TABLES, BEGIN or the end of the connection; `FLUSH TABLES WITH READ LOCK` holds back all writes. Reads are not blocked. `--single-transaction` still gives no snapshot (no MVCC); use the default mode.
- Range conditions, `LIKE 'prefix%'` and `ORDER BY ... LIMIT` on indexed text columns (DATETIME, DATE, VARCHAR) read the whole table: `created >= '2024-02-01' AND created < '2024-02-02'` took 63 ms and `ORDER BY created DESC LIMIT 5` 100 ms on 100,000 rows. String index keys sort like the values, so both now read a slice of the index (2 ms and 0.05 ms). `DESC` needs a NOT NULL column (NULL rows have no index entry); numbers stored in a text column are always candidates.
- Inside a transaction, a JOIN with GROUP BY read the joined table as it was before the transaction: rows the transaction had inserted were missing and rows it had updated or deleted showed their old values (non-grouped joins were correct). The grouped join now reads the joined table through the transaction's pending writes like the other join paths.
- ORM-shaped queries read whole tables. Index selection only recognized bare column names, so `WHERE t.id = 5` - every ORM qualifies its columns - scanned the table (50 ms instead of 0.05 ms on 100,000 rows); a JOIN read both tables in full and hash-joined them whatever its WHERE (190 ms for a select_related by primary key); and an uncorrelated `x IN (SELECT ...)`, EXISTS or scalar subquery ran once per outer row (over 60 s on 100,000 rows). Qualified references to the scanned table now use its indexes; a JOIN reads its first table through the WHERE's indexes and an INNER or LEFT JOIN reads a joined base table through an ON equality on its primary key or an index (RIGHT and FULL joins still read it in full); uncorrelated subqueries run once per statement and `col IN (SELECT ...)` looks up the subquery's values in col's index; `id < n` / `id <= n` on an integer primary key reads the key range when no key is negative.
- Dumps lost table definitions. FULLTEXT keys in CREATE TABLE and `ALTER TABLE ... ADD FULLTEXT` were parsed and dropped, and SHOW CREATE TABLE never listed full-text indexes (also not those of `CREATE FULLTEXT INDEX`), so a mysqldump of the server came back without them and MySQL then rejected `MATCH ... AGAINST` on the restored tables. They are full-text indexes now, listed by SHOW CREATE TABLE (`FULLTEXT KEY`) and information_schema.STATISTICS (`INDEX_TYPE` FULLTEXT), droppable with `ALTER TABLE ... DROP INDEX`, and copied by CREATE TABLE LIKE. The CLI dump (`DB.TableSchema`) and CREATE TABLE LIKE wrote each column's storage class instead of its declared type, so a restored or copied table lost VARCHAR lengths, DECIMAL scales, integer ranges, UNSIGNED/ENUM checks and DATETIME/JSON result types; they write the declared type now.
- A dropped full-text index came back on the next open (its persisted definition was never deleted), and DROP TABLE left the table's full-text and vector indexes behind, so loading a dump a second time (DROP TABLE IF EXISTS, then CREATE TABLE with the same FULLTEXT key) failed with "already exists". Full-text indexes now also follow RENAME COLUMN, RENAME TABLE and DROP COLUMN, and rollback restores them.
- `ORDER BY <integer primary key> [DESC] LIMIT n [OFFSET m]` (the latest N rows, keyset pagination) read and sorted the whole table (100 ms on 100,000 rows); it walks the table's sorted keys from the matching end, applying the WHERE, and reads only the rows it needs. `MIN`/`MAX` of such a key without a WHERE read the first live row at the matching end.
- GROUP BY queries and aggregates the fast path does not take (`COUNT(DISTINCT ...)`, `AVG(x) + 1`) read the whole table even when an index or a primary key range served the WHERE (270 ms instead of 10 ms on 100,000 rows); they read the candidates now (`effectiveTableDataForWhere`).
- `cobaltdb-server` ran without its background maintenance: it built the engine options from scratch, leaving the scheduler, auto-checkpoint, auto-vacuum and auto-analyze switched off, so the WAL grew until shutdown (and was replayed in full on the next start; 223 MB after ten minutes of sysbench). The server now starts from the engine's defaults. A checkpoint also runs when the WAL passes `Maintenance.CheckpointWALBytes` (256 MiB by default, checked every 15 seconds), so heavy writes cannot grow it without bound between the 5-minute checkpoints.
- Transactions on larger tables were orders of magnitude slow (found with sysbench against the server): after a transaction's first write to a table every statement on it scanned the whole table (indexes were skipped while it had buffered writes), every SQL `COMMIT` rewrote whole table trees to disk, and `SUM`/`AVG`/`MIN`/`MAX` with a WHERE read the whole table even when the WHERE was a primary key range. Indexes are now used with the transaction's written rows added to the candidates, COMMIT relies on the WAL (checkpoints write pages, as `Tx.Commit` already did), and the aggregate fast path reads index candidates. sysbench oltp_read_write on 2 x 100,000 rows went from 21 to about 600 transactions per second, oltp_read_only from 40 to about 1,200.
- Concurrent transactions that delete and re-insert the same key could fail with a duplicate key instead of a retryable conflict: COMMIT applied the key's tombstone before its new row, so another statement could see it missing, and an INSERT of a key the transaction had found absent ran into a concurrent insert. COMMIT now applies each key's final row only, a DELETE by primary key records a missing row in the read set, and such an INSERT is a conflict (MySQL 1213), as MySQL's gap locks make it a deadlock.
- A multi-row INSERT (also REPLACE and ON DUPLICATE KEY UPDATE) reported its last AUTO_INCREMENT value as LAST_INSERT_ID; MySQL reports the first, and clients number the batch from it. GORM's batch creates gave rows their neighbours' ids, so later inserts referenced the wrong rows or failed foreign key checks.
- A prepared `COUNT(*)` whose WHERE applies a function to a parameter failed at PREPARE (the probe's NULL parameters reached the COUNT fast path), and `JSON_EXTRACT(doc, NULL)` was an error instead of NULL. Verified with GORM 1.25 (AutoMigrate, associations, preload, JSON queries, upserts, transactions, soft delete).
- A parenthesized join on the right of a join, `x LEFT JOIN (a INNER JOIN b ON ...) ON ...` (Sequelize's belongsToMany include), failed to parse; it now runs as a group (a derived table whose columns keep their table aliases), so x rows whose a has no b are kept, as in MySQL. `CHAR(n) BINARY` column attributes parse; an unnamed foreign key can be dropped by the name information_schema reports (`t_ibfk_N`), and `ALTER TABLE ... ADD FOREIGN KEY` without a name gets MySQL's next `t_ibfk_N` (it was refused). JSON (and other declared) result types are kept for joins with derived tables or join groups. Verified with Sequelize 6 (sync force/alter, includes, transactions, upserts) over mysql2.
- Fully qualified information_schema columns (`information_schema.columns.table_name`, as SQLAlchemy's MySQL inspector writes them) failed to parse. Verified with SQLAlchemy 2.0 (create_all, inspection, ORM, upserts) and Django 5.1 (migrate, ORM) through PyMySQL.
- JSON paths with quoted member names (`$."key"`, `$."a b"."c.d"`) read the quotes as part of the name and matched nothing. Django writes every JSONField key lookup this way, so `filter(meta__vip=True)` returned no rows.
- `JSON_KEYS` returned a Go slice, printed as `[a b]`; it returns a JSON array in MySQL's key order.
- A UNION/INTERSECT/EXCEPT in a derived table or CTE ignored its own ORDER BY, LIMIT and OFFSET and returned every row; INTERSECT ALL and EXCEPT ALL now count copies, and the two sides must have the same number of columns.
- Server-side prepared statements with `LIMIT ?` failed at prepare with
  "LIMIT must be a non-negative integer" (go-sql-driver prepares every
  query with arguments, as do mysql2's `execute` and Connector/J server
  prepared statements), so paginated queries failed. The prepare ran the
  statement with NULL parameters to learn its columns, which also made
  every prepared `WHERE id = ?` scan the whole table (as slow as a full
  scan per query) and made preparing `SELECT GET_LOCK(...)` take the lock.
  Prepares now run SELECTs with `LIMIT 0`, which reads no rows, and skip
  lock functions.

- Concurrent autocommit writes to the same rows of a disk database failed
  with "commit failed: transaction conflict": 8 connections each running
  `UPDATE c SET n = n + 1` fifty times lost 283 of 400 updates (each
  reported as an error). Autocommit statements run as implicit
  transactions validated at commit; a conflicting INSERT, UPDATE or DELETE
  is now re-run until it commits, as MySQL would make it wait. A conflict
  inside an explicit transaction is still returned to the application.

- MySQL TLS connections could hang for 10 seconds and fail: when the
  client's TLS ClientHello arrived in the same segment as its SSL request,
  the server had already buffered it and ran the TLS handshake on the raw
  connection without those bytes.

- A MySQL client connecting without a database got the auth plugin name
  as its database: `DATABASE()` returned `mysql_native_password`.

- A WHERE on the first column of a composite index missed every row with
  NULL in one of the index's other columns (such rows are not in the
  index), so SELECT and COUNT(*) dropped them and UPDATE and DELETE
  silently skipped them. A composite index now serves such lookups only
  when its other columns are NOT NULL; a single-column index is preferred.

- A WHERE on the first column of a composite UNIQUE index (`UNIQUE (a, b)`,
  `WHERE a = ?`) found no rows: SELECT returned nothing, COUNT(*) returned
  0, and UPDATE and DELETE succeeded with 0 rows affected. Composite
  indexes are now searched by prefix.
- An `AS OF` query with a WHERE on an indexed column missed rows deleted
  after the AS OF time (indexes hold only live rows); AS OF queries scan
  the table.
- `SELECT COUNT(*) ... WHERE col = ?` scanned the whole table even when
  `col` was indexed (130 ms at 160,000 rows); it counts through the index
  (5 µs).
- `WHERE col IN (...)`, an `OR` of indexable equalities and a `BETWEEN`
  on an INTEGER column (up to 1,024 values) scanned the whole table even
  with a primary key or index on the column: 200 ms per query at 200,000
  rows, against 30 µs for `col = ?`. ORMs emit IN lists for every eager
  load. They are now one lookup per value (SELECT, COUNT(*), UPDATE and
  DELETE), and rows found through several lookups come back once, in table
  order.
- `pk > ?`, `pk >= ?` (also written `? < pk`) and a wider `BETWEEN` on a
  single INTEGER primary key with a lower bound >= 0 (keyset pagination,
  "rows after the last seen id") scanned the whole table; when the range
  holds under a quarter of the table it is read from the table's sorted
  key set. A table queried this way keeps that set up to date on writes
  from then on (about 10-25% on its inserts, as for index trees).
- A full table scan (every SELECT, COUNT(*) or aggregate without a usable
  index) copied each row into its own allocation and sorted all rows on one
  core: 110 ms of tree work at 200,000 rows. Values are copied into shared
  16 KiB blocks and large scans sort in parallel runs that are then merged
  (about 45 ms).

- Lookups through a non-unique index (`WHERE col = ?` on an indexed
  column) visited every key of the index and sorted the matches, so they
  grew linearly with the table: 10 ms per lookup at 200,000 rows, against
  6 µs for primary-key and unique lookups. Index trees now keep a sorted
  key set (built on their first lookup) and read only the keys in range:
  64 µs at 200,000 rows. Writes to looked-up indexes cost about 10-25%
  more.

- Foreign key checks no longer scan whole tables. A child INSERT or an
  UPDATE of a foreign key looked for the parent row by decoding every row
  of the parent table, so bulk-loading children was quadratic (80,000
  children of 40,000 parents did not finish in five minutes; it now takes
  well under a second); the parent is found by primary key. A parent
  DELETE or key UPDATE decoded every row of the child table even when an
  index covered the foreign key; an index on exactly the foreign key
  columns is now used (about 30x faster on 80,000 children). As in MySQL,
  index foreign key columns that parents are deleted or updated through.

- `DESCRIBE` and plain `SHOW COLUMNS` reported internal type names
  (`INTEGER`, `TEXT`), a missing default as the string `"NULL"`, a string
  default with its quotes, and no `MUL` key or table-level PRIMARY KEY
  columns; they now read information_schema like `SHOW FULL COLUMNS`
  (`bigint`, `text`, a real NULL, `MUL`). `DEFAULT NULL` read as the
  string `NULL` in `information_schema.COLUMNS`. COM_FIELD_LIST follows,
  so INTEGER/REAL columns are sent as LONGLONG/DOUBLE instead of the
  32-bit LONG and single-precision FLOAT.

- `CAST(x AS UNSIGNED|SIGNED)` returned x unchanged (a string stayed a
  string, 3.7 stayed 3.7); it is an integer, rounding a fractional number
  as MySQL does. `CAST(x AS DECIMAL(p, s))` rounds to s digits (0 without
  a scale) and `CAST(x AS CHAR(n))` keeps n characters.
- `SHOW VARIABLES`, `SHOW STATUS`, `SHOW WARNINGS` and `SHOW ERRORS`
  returned the table list.
- Joins with USING/NATURAL: grouped and aggregate queries ran them as
  cross joins (`COUNT(*) FROM a JOIN b USING (k)` counted every pair); an
  unqualified USING column of a RIGHT or FULL join read the left table
  (NULL for rows only the right table has); a second USING compared with
  the table just before it instead of the joined column; `SELECT *`
  listed the joined column of both tables (it is shown once, first).
- Grouped joins: a SELECT expression whose alias named a column returned
  that column (`SELECT a.id + 10 AS id ... GROUP BY a.id + 10` gave a.id).
- Authorization: tables read by subqueries in an upsert's update values
  (`ON CONFLICT DO UPDATE`, `ON DUPLICATE KEY UPDATE`) and in `RETURNING`
  were not checked, so a user allowed to write one table could read any
  table through them.
- SET dropped the quotes of string literals from its value text, so
  `SET @v = 'a, b'`, `SET @v = CONCAT(...)` and `SET @v = (SELECT ...)`
  stored garbage, and a procedure's `SET out_param = 'abc'` read `abc` as
  a column. User variable assignments are evaluated as expressions.
- `ABS` of an integer went through float64 (`ABS(-9223372036854775807)`
  lost its low digits) and negating the smallest BIGINT wrapped to itself;
  integers keep their precision and `-(-9223372036854775808)` overflows
  to a float like other integer overflow.
- `DATE`/`DATETIME`/`TIME` returned a value that is not a date unchanged
  (`DATE('2024-13-01')` was `'2024-13-01'`); it is NULL, as in MySQL.
- Native protocol: connections had no session, so `SET FOREIGN_KEY_CHECKS`
  and user variables had no effect there.
- MySQL protocol: `SELECT @...` queries were answered with a single
  hard-coded column chosen by substring, so the multi-variable query MySQL
  Connector/J sends on connect got one column back and `SELECT @v` ignored
  `SET @v`. They now run in the engine.
- A column `DEFAULT CURRENT_TIMESTAMP` (or `CURRENT_DATE`) stored the
  literal text `'CURRENT_TIMESTAMP'` instead of the current time. Rows
  inserted before this fix keep that text.
- `CURRENT_DATE`, `CURRENT_TIME`, `CURRENT_TIMESTAMP`, `LOCALTIME` and
  `LOCALTIMESTAMP` work without parentheses (they failed with "column not
  found"); a backquoted `` `current_date` `` is still a column.
- MySQL protocol: a result column whose rows held values of different types
  (`CASE WHEN ... THEN 1 ELSE 2.5 END`, `IIF(c, int_col, real_col)`, an
  integer product that overflowed into a float) was declared with the first
  row's type. Prepared statements then returned 2.5 as 2 and strings as 0,
  and the text protocol failed on the second row. The declared type now
  fits every row.
- A REAL value of magnitude 1e19 or more read back as a wrong integer
  (1e20 as 7766279631452241920) when the same row held text that needed
  escaping (a quote, backslash or tab); comparisons and aggregates used the
  wrong value too. The stored data was correct; the row decoder wrapped
  the 20-digit number into an int64.
- An UPDATE that changed a row's primary key on a disk database (or inside
  any explicit transaction) dropped the row from the table's non-unique
  secondary indexes: queries using the index, and UPDATE/DELETE with a
  WHERE on the indexed column, silently skipped the row. Run `REINDEX` on
  databases whose primary keys were updated before this fix.
- In a grouped JOIN, `ORDER BY t1.s` (or `ORDER BY 1` naming it) sorted by
  `t2.s` when both tables have a column `s`.
- `DB.Close` could hang forever when it ran while a scheduled backup (or any
  scheduler job needing the database lock) was in progress.
- `SELECT t.id FROM t ORDER BY t.s` ignored the ORDER BY item when the
  qualified column was not in the SELECT list.
- A derived table selecting `*` (or `t.*`) in a JOIN lost all its columns:
  `SELECT a.v, x.w FROM a JOIN (SELECT * FROM b) x ...` returned only `a.v`.
- `SELECT owner, SUM(amt) FROM acc JOIN tx ...` with `amt` (unqualified) in a
  joined table returned NULL for SUM/MIN/MAX/AVG and 0 for COUNT: the
  aggregate's column was looked up only in the FROM table. The same happened
  through views and CTEs defined over a join.
- A view used in a JOIN lost its columns (`SELECT t.a, v.b` returned only
  `t.a`; `SELECT *` omitted the view's columns), and a simple view joined to
  a table holding the same columns failed with "ambiguous column name".
- ORDER BY items that were silently ignored now sort: expressions in
  grouped queries (`ORDER BY -dept`, `ORDER BY SUM(v) * -1`), expressions in
  JOINs (`ORDER BY b.x - a.x`, `ORDER BY 1` on an expression column) and
  window functions (`ORDER BY ROW_NUMBER() OVER (...)`). SELECT aliases may be
  used inside ORDER BY expressions (`ORDER BY total * -1`).
- Explicit `RANGE` window frames were computed as `ROWS`: `RANGE BETWEEN
  UNBOUNDED PRECEDING AND CURRENT ROW` left out the current row's peers and
  `RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING` covered two rows instead of the
  values within 2. A value-offset `RANGE` frame now requires exactly one
  ORDER BY expression.
- A correlated subquery could use an outer column only when qualified
  (`o.cust`); an unqualified name that only the outer query has failed with
  "column not found". It now resolves to the outer row, as in MySQL, when no
  table of the subquery has the column and exactly one outer column does.
- In a JOIN, an error while evaluating the WHERE clause or an ON condition
  (an unknown column, division by zero, a failing subquery) was swallowed:
  the query returned no rows and no error. Such errors are now reported, as
  they already were for single-table queries.
- An unqualified column that exists in both a derived table (a subquery in
  FROM) and another joined table bound silently to one of them; it is now an
  "ambiguous column name" error, as it already was for base tables, CTEs and
  views.
- A window aggregate with an explicit frame (e.g. a running SUM) ignored the
  query timeout while it scanned each row's frame, running several times
  past the deadline. It now stops when the query is canceled.
- `REPLACE ... SELECT` and `REPLACE ... RETURNING` inside a transaction were
  applied to the shared tables immediately, so other sessions saw them
  before COMMIT. They are now buffered like every other write.
- The first INSERT into an empty partition after a reopen created the
  partition's tree under the catalog read lock, racing concurrent queries
  (a concurrent map write can crash the process). Partition trees are now
  created with the table and on load.
- VACUUM, which AutoVacuum runs in the background by default, rebuilt each
  table and index into a new tree. A transaction that had written before
  the rebuild committed into the old tree, so its rows and index entries
  silently disappeared. VACUUM now removes expired rows in place.
- The data file only grew: pages a tree stopped using were never reused.
  Pages released by shrinking trees are reused immediately, and pages of
  dropped tables and indexes are reclaimed when the database is next opened.
- Reading a key that a large table had evicted from memory re-read the
  tree's pages without waiting for a concurrent flush, which rewrites those
  pages in place: the read could combine old and new pages (wrong data, or a
  spurious checksum error). Such reads now wait for the flush.
- Rows larger than ~64 KiB could not be written to a disk database (the WAL
  record length was a 16-bit field). WAL records now carry up to 16 MiB;
  existing WAL files are read unchanged.
- `SELECT … FOR UPDATE` could let a lost update through: it recorded its
  read set in a pass separate from the scan that returned the rows, so a
  concurrent write in between made it record a newer value than the one the
  application saw, and commit validation passed. FOR UPDATE statements now
  exclude writers for their duration.
- A crash while pages were being written (a checkpoint, the background
  flusher or a cache eviction) left trees mixing old and new pages, and the
  database could not be opened. The data file now has a rollback journal
  (`<db>-journal`); on open, an interrupted set of page writes is rolled back
  to the last consistent image and the WAL is replayed over it. Keep the
  journal file with the database; backup restore removes a stale one.
- Data pages had no checksum, so bytes damaged on disk came back as
  silently changed rows. Table and index trees now store a CRC-32C of their
  contents and verify it on load; damage fails with `btree.ErrTreeChecksum`.
  Existing files open unchanged and gain the checksum on their next write.
- A table or index tree larger than ~4 MiB could not be checkpointed,
  committed or closed. Such trees are now written in root format v2 (the root
  page lists directory pages that list the data pages), raising the per-tree
  ceiling to ~4 GiB. Files written before this change still open (format v1).
- Close truncated the WAL after a failed catalog save, losing every
  acknowledged row of a table past ~4 MiB; checkpoint did not flush index
  trees; a torn final WAL record made the database unopenable; a database
  whose process died right after creation could never be opened again.
- UNIQUE was not enforced across concurrent transactions or for disk-database
  autocommit inserts; mixing autocommit and explicit transactions lost updates
  on `:memory:`; REPLACE was visible before COMMIT; a `Tx` used from another
  goroutine escaped its transaction.
- Hot backups taken during DDL could not be opened; encrypted backups lacked
  their key-derivation salt; a failure to save the salt is now fatal.
- Replication: pending statements are buffered per transaction and the log
  follows commit order.
- SQL results: NULL handling in IN/BETWEEN, windows over aggregates,
  `EXCLUDED.col` in ON CONFLICT, NULL ordering in set operations, date
  modifiers and date casts.

### Added

- **Multi-database mode** (`cobaltdb-server -multi-database`, `[mysql]
  multi_database`). Without it every database name refers to the one
  engine database: two applications on one server share tables, and
  DROP DATABASE of one drops the other's objects. With it each database
  (CREATE DATABASE, USE, the handshake's database) is its own engine
  database under `<data>/databases/<name>/`, opened on first use; names
  the default database already knows (its default name and names clients
  used before) stay with it, so existing data keeps its name. Unknown
  databases are MySQL's 1049, CREATE of an existing one 1007, DROP of a
  missing one 1008; SHOW DATABASES and SCHEMATA list all of them; CREATE
  and DROP DATABASE need an admin account. Not covered: queries joining
  tables of two databases (`otherdb.t` reads the current database's `t`),
  switching databases inside a transaction (refused), and replication,
  hot backup and the native protocol, which serve the default database.
- Derived tables holding a WITH query, `FROM (WITH c AS (...) SELECT
  ...) x` (non-recursive CTEs, inlined).
- `CREATE VIEW v AS (SELECT ...)` and `CREATE VIEW v AS WITH c AS (...)
  SELECT ...` (non-recursive CTEs are inlined as derived tables), and
  `WITH RECURSIVE ... UPDATE` / `... DELETE` (the CTEs are materialized
  first). Metabase's migrations need all three.
- Index comments: `KEY k (a) COMMENT '...'`, `CREATE INDEX ... COMMENT`
  and `ALTER TABLE ... ADD INDEX/UNIQUE ... COMMENT` are stored with the
  index (`IndexDef.Comment`) and shown by SHOW CREATE TABLE,
  `information_schema.STATISTICS.INDEX_COMMENT` and SHOW INDEX's
  `Index_comment`. They were parsed and dropped, so a dump reloaded
  without them.

- **information_schema queries that name TABLE_NAME build only those
  tables' rows** (`TABLE_NAME = 'x'` or `IN (...)`,
  `informationSchemaTableFilter`), and each table's keys are worked out
  once per query: a per-table schema check cost O(tables) and COLUMN_KEY
  O(columns x indexes). Moodle's install went from over ten minutes to 42
  seconds (MySQL 8.4: 2 min 43 s).

- **PrestaShop installs and runs.** `PRIMARY KEY name (cols)` and
  `PRIMARY KEY USING BTREE (cols)` parse (the name is ignored, as in
  MySQL); an INSERT source may be a parenthesized query, `INSERT INTO t
  (a, b) (SELECT ...)`, and either form may be followed by UNION.

- **Non-reserved keywords as names; typed temporal literals.** Keywords
  MySQL does not reserve name tables, columns and aliases unquoted, as in
  MySQL: Gitea's table `action` and its heatmap query (`... AS timestamp
  ... GROUP BY timestamp`) failed with "expected IDENTIFIER", and columns
  named `end`, `offset`, `view`, `begin` or `commit` failed in
  expressions. `DATE '2024-01-01'`, `TIME '10:00:00'` and `TIMESTAMP
  '2024-01-01 10:00:00.5'` (precision from the literal) parse.

- **Optional TLS on the MySQL protocol by default.** Without `-tls`,
  cobaltdb-server offers TLS to MySQL clients with a self-signed
  certificate it keeps in the data directory (`mysql-server-cert.pem`,
  `mysql-server-key.pem`; regenerated once expired), as MySQL does with
  `auto_generate_certs`, so clients that require TLS (`--ssl-mode=REQUIRED`,
  cloud-style connection strings) can connect; plaintext clients still
  can. `-mysql-auto-tls=false` / `[mysql] auto_tls = false` turns it off.

- **FORMAT locales; LCASE/UCASE.** `FORMAT(x, d, locale)` uses the
  locale's decimal point, thousands separator and grouping (MySQL 8.4's
  table: de_DE `1.234.567,89`, fr_FR `1234567,89`, ru_RU `1 234 567,89`,
  en_IN `1,23,45,67,890.5`, ...; unknown locales format as en_US); the
  locale was ignored. LCASE and UCASE are LOWER and UPPER.

- **GET_FORMAT and STR_TO_DATE %r.** `GET_FORMAT({DATE | TIME | DATETIME |
  TIMESTAMP}, 'USA' | 'JIS' | 'ISO' | 'EUR' | 'INTERNAL')` returns MySQL's
  standard formats (it failed to parse), and STR_TO_DATE reads `%r`
  (`hh:mm:ss AM|PM`; it returned NULL).

- **Scheduled events** (MySQL's event scheduler): `CREATE EVENT [IF NOT
  EXISTS] e ON SCHEDULE {AT t | EVERY n unit [STARTS t] [ENDS t]} [ON
  COMPLETION [NOT] PRESERVE] [ENABLE | DISABLE] [COMMENT 's'] DO body`
  (one statement or BEGIN ... END with the stored program statements),
  `ALTER EVENT` (schedule, completion, RENAME TO, ENABLE/DISABLE, COMMENT,
  DO), `DROP EVENT [IF EXISTS]`, `SHOW EVENTS`, `SHOW CREATE EVENT` and
  information_schema.EVENTS; dumps made with `mysqldump --events` load.
  Events run with the job scheduler, checked every second, in a session of
  the creator's time zone; a one-time event is dropped after its run (or
  disabled with PRESERVE). Errors in a body are logged.
- **SLEEP(n)** (a killed query interrupts it and returns 1).

- **LOAD DATA [LOCAL] INFILE.** With LOCAL over the MySQL protocol the
  server asks the client for the file (clients must allow local files, as
  for MySQL); a server file is read only inside the directories of
  `Security.FDWAllowedDirs` (`-fdw-allowed-dir`; MySQL's secure_file_priv,
  error 1290 otherwise). Field and line terminators, (OPTIONALLY) ENCLOSED
  BY with doubled enclosures, ESCAPED BY with `\N` for NULL, LINES
  STARTING BY, IGNORE n LINES, a column list with `@variables` and SET,
  REPLACE and IGNORE are read as MySQL reads them; LOCAL skips duplicate
  keys unless REPLACE. Rows go through ordinary INSERTs (constraints,
  defaults and triggers apply) in the statement's transaction, so a
  failing row loads nothing. Refused on a replication master (it is not
  replicated).

- **information_schema.PARAMETERS lists routine parameters** (mode, name,
  type with length, precision and scale; a function's return type at
  position 0), so database tools show procedure and function signatures;
  it was empty. Parameter and RETURNS types keep their text as declared
  (`ParamDef.TypeText`; RETURNS read "VARCHAR (20)").

- **BIT_AND, BIT_OR and BIT_XOR aggregates** (grouped, joined, without
  FROM and as window functions; over no rows BIT_AND is all ones and the
  others 0, as in MySQL).

- **INVISIBLE columns** (MySQL 8.0.23): `c INT INVISIBLE`, `ALTER TABLE t
  ALTER COLUMN c SET VISIBLE | INVISIBLE`, `MODIFY ... INVISIBLE`. They
  are left out of `SELECT *` and of an INSERT without a column list, read
  and written when named, shown with EXTRA `INVISIBLE` and in SHOW CREATE
  TABLE; a table keeps at least one visible column (4028).
- **Functional indexes** (MySQL 8.0.13): key parts written `(expr)` in
  CREATE INDEX, ALTER TABLE ADD INDEX/UNIQUE and CREATE TABLE KEY/UNIQUE
  KEY (`UNIQUE ((LOWER(email)))`) are stored, as in MySQL, in hidden
  generated columns the index covers: uniqueness holds on the expression,
  a WHERE repeating the expression uses the index, SHOW CREATE TABLE, SHOW
  INDEX and STATISTICS show the expression, DROP INDEX removes the hidden
  columns, dropping a column the expression reads fails with 3837, and an
  index on a bare column in parentheses fails with 3762. CREATE TABLE LIKE
  and CLI dumps recreate them. ON DUPLICATE KEY UPDATE finds the row a
  functional unique key conflicts with (`upsertFunctionalKeyValue`).

- **Stored program compound statements.** Procedure, function and
  trigger bodies may declare local variables (`DECLARE x INT DEFAULT 0`),
  assign them (`SET`, `SELECT ... INTO`), branch (`IF`/`ELSEIF`, the CASE
  statement), loop (`WHILE`, `REPEAT ... UNTIL`, labeled `LOOP` with
  `LEAVE`/`ITERATE`), nest `BEGIN ... END` blocks, read cursors
  (`DECLARE ... CURSOR FOR`, `OPEN`, `FETCH ... INTO`, `CLOSE`) and handle
  conditions (`DECLARE CONTINUE|EXIT HANDLER FOR NOT FOUND | SQLEXCEPTION
  | SQLSTATE '...' | errno`); they failed with "unexpected token:
  DECLARE". Stored functions may have such a body ending in `RETURN`.
  OUT/INOUT parameters write back to the `@variable` given for them
  (`CALL p(1, @r); SELECT @r`), and `SELECT ... INTO @v` works outside
  stored programs. Errors use MySQL's codes (1172, 1327, 1329, 1339).

- **`ALTER TABLE ... ALTER INDEX i VISIBLE | INVISIBLE`** (MySQL 8, used
  by migration tools) is accepted for an existing index; a missing one
  fails with 1176. Visibility only steers MySQL's optimizer, so every index
  stays in use.
- **CTAS with column definitions**: `CREATE TABLE t (id INT PRIMARY KEY,
  note VARCHAR(5) DEFAULT 'n') [AS] SELECT ...` (it failed to parse). As
  in MySQL, declared columns the query does not return come first, then
  the query's columns in its order, declared ones with their definition,
  keys and constraints. A CTAS query may be a set operation (UNION).
- **CTAS keeps declared column types.** A column the query reads from a
  table column (or MIN/MAX of one, SUM/AVG of a DECIMAL) gets that type
  (VARCHAR(10), DECIMAL(6,2), DATETIME(3), ENUM(...), INT UNSIGNED), as in
  MySQL; it got a type inferred from the values, so VARCHAR became TEXT,
  DECIMAL became REAL and ENUM checks were lost.

- **Stored functions.** `CREATE FUNCTION f(x INT) RETURNS INT
  [DETERMINISTIC ...] RETURN expr` (or `BEGIN RETURN expr; END`), `DROP
  FUNCTION [IF EXISTS]` and `SHOW CREATE FUNCTION` now work. Functions are
  callable anywhere an expression is, persist, roll back with their
  transaction, and are listed by information_schema.ROUTINES and SHOW
  FUNCTION STATUS. CREATE FUNCTION used to fail to parse. Bodies with more
  than one RETURN expression are not supported yet. An unknown function is
  now reported as MySQL's 1305.
- **ALTER TABLE ... ADD COLUMN of a generated column.** It was refused
  ("declare it in CREATE TABLE"), so a migration adding one failed. The
  column is now computed for the existing rows and kept current by later
  writes, as in MySQL.
- **MySQL 8.0 table value constructors and derived column lists.** `TABLE
  t`, `VALUES ROW(1, 'x'), ROW(2, 'y')` (columns `column_0`, ...),
  derived tables with column lists (`(SELECT ...) AS t (a, b)`,
  `(VALUES ROW(...)) AS t (a, b)`), and `INSERT INTO t TABLE s` /
  `INSERT INTO t VALUES ROW(...)` now parse and run as in MySQL. A column
  list of the wrong length fails with 1353.
- `cobaltdb-server -checkpoint-interval` (config `[storage] checkpoint_interval`, default 5m) sets the time between automatic checkpoints; it was fixed at 5 minutes.
- `cobaltdb-server -pprof-addr 127.0.0.1:PORT` serves Go's runtime
  profiles at `/debug/pprof/` (loopback addresses only; off by default),
  to diagnose memory growth or stalls in a running server.
- `ALTER TABLE ... RENAME {INDEX | KEY} old TO new` (`Catalog.RenameIndex`;
  undone by ROLLBACK; errors 1061 and 1176 as in MySQL).
- `LATERAL` derived tables: `FROM t, LATERAL (SELECT ... WHERE x = t.col)
  alias`, `[CROSS | LEFT] JOIN LATERAL (...) alias [ON TRUE]`. The subquery
  runs once per row of the table it reads (`expandOneLateral`, sharing
  `mergeLateral` with JSON_TABLE). A comma join may now follow an explicit
  JOIN (`FROM a JOIN b ON ..., c`), which failed to parse.
- Row-value IN subqueries: `(a, b) [NOT] IN (SELECT x, y ...)`, e.g. the
  greatest-n-per-group query `WHERE (dept, salary) IN (SELECT dept,
  MAX(salary) ... GROUP BY dept)`, with MySQL's NULL semantics and error
  1241 for a column-count mismatch (`EvalContext.EvalRowInSubquery`; a
  cached result is probed through an index on its first column).
- MySQL multi-table UPDATE and DELETE: `UPDATE a JOIN b ON ... SET a.x = ..., b.y = ...` updates both tables (the second table's columns were "not found"), and `DELETE a, b FROM a JOIN b ON ...` deletes from both (a parse error). Every table's rows and values come from one evaluation of the join; each table is changed by the single-table path, so constraints, triggers and ROLLBACK apply.
- Statements admin tools and drivers send: `SHOW OPEN TABLES`, `SHOW PRIVILEGES`, `SHOW PLUGINS`, `SHOW MASTER STATUS` / `SHOW BINARY LOG STATUS` / `SHOW REPLICA STATUS` (empty, as MySQL without a binary log), `SHOW BINARY LOGS` (MySQL error 1381), `SHOW DATABASES LIKE/WHERE`, `performance_schema.session_variables` / `global_variables` / `session_status` / `global_status`, and `EXPLAIN [ANALYZE] FORMAT=...`.
- Window frames `RANGE BETWEEN INTERVAL n unit PRECEDING / FOLLOWING` over a date or datetime ORDER BY key (rolling time windows); MONTH/QUARTER/YEAR shift by calendar like DATE_ADD.
- MySQL forms `TRIM([LEADING|TRAILING|BOTH] [remstr] FROM str)`, `SUBSTRING(str FROM pos [FOR len])`, `MID()`, `ADDDATE()` and `SUBDATE()` (parse errors or unknown functions before). `JSON_TYPE` returns MySQL's names (`ARRAY`, `OBJECT`, `INTEGER`, `DOUBLE`, `STRING`, `BOOLEAN`, `NULL`; NULL for SQL NULL) instead of lower-case ones.
- `GROUP BY ... WITH ROLLUP` with `GROUPING()`: super-aggregate rows with NULL in the rolled-up columns, in MySQL's order (subtotals after their groups, the grand total last), with HAVING, ORDER BY and LIMIT. It was a parse error.
- `CREATE VIEW ... AS SELECT ... UNION [ALL] / INTERSECT / EXCEPT SELECT ...` (with ORDER BY/LIMIT and a view column list); it was refused. The view is kept as `SELECT * FROM (<set operation>)` and persists.
- `JSON_TABLE(doc, path COLUMNS (...)) AS alias` in FROM: `FOR ORDINALITY`, typed `PATH` columns with `DEFAULT/NULL/ERROR ON EMPTY/ON ERROR`, `EXISTS PATH` and sibling `NESTED PATH` clauses, with a literal or parameter document or a lateral one reading a column of an earlier table (`FROM t, JSON_TABLE(t.doc, '$.items[*]' ...)`, also `LEFT JOIN ... ON TRUE`). Results match MySQL 8.4.
- `[INNER] JOIN t` without `ON` is accepted as a cross join, as in MySQL (it was a parse error).
- User variable assignment in expressions: `SELECT @r := @r + 1 AS rn ... FROM t, (SELECT @r := 0) init`, running totals and `SELECT @m := MAX(id) FROM t` now work as in MySQL (they were parse errors). Assignments are evaluated row by row against the session's variables, so later statements see the values; such statements bypass the statement cache and the parallel scan. Prepared statements (COM_STMT_PREPARE) accept them too.
- `ALTER TABLE ... ADD [CONSTRAINT name] PRIMARY KEY (cols)` on a table without one and `ALTER TABLE ... DROP PRIMARY KEY` (ADD failed with "changing the primary key is not supported", DROP did not parse), as migrations emit them. Every row is written again under its new key and the indexes are rebuilt; as in MySQL the key's columns become NOT NULL, NULLs and duplicates fail the statement, an AUTO_INCREMENT column must remain the first column of a key, and a rolled-back transaction restores the old key. The change is refused while a transaction has uncommitted writes to the table, and for partitioned tables.
- `DROP {DATABASE | SCHEMA} [IF EXISTS] name` drops every trigger, procedure, view, materialized view and table of the database, as MySQL does, and the database stays usable (what ORMs' EnsureDeleted and test fixtures expect). The engine has one database, so only names clients have used for it exist - the session's database, the default name, and names given at connect time, by USE or by CREATE DATABASE; any other name fails with error 1008 (a no-op with IF EXISTS) instead of emptying the database. `ALTER {DATABASE | SCHEMA} [name] options` is accepted and changes nothing (tables take their collation from their own options and `default_collation`).
- Status variables `Select_scan` (SELECTs and joins that read their first table in full) and `Select_full_join` (joins that read a joined table in full instead of through an index), as in MySQL, for finding queries that need an index.
- `cobaltdb-server -default-collation` (`[storage] default_collation`, `engine.Options.DefaultCollation`): the collation of tables created without a COLLATE or CHARSET option. With `utf8mb4_0900_ai_ci` the tables ORMs create get MySQL's case-insensitive comparisons and UNIQUE (verified with Django's `iexact`/`icontains`/`contains` lookups); the default stays byte-wise `utf8mb4_bin`, and existing tables keep their collation.
- Server description variables MySQL tools read at connect were NULL: `@@hostname`, `@@port` (the server's MySQL port), `@@server_id`, `@@server_uuid`, `@@version_compile_os/machine`, `@@protocol_version`, `@@have_ssl`, `@@default_storage_engine`, `@@innodb_version`, `@@gtid_mode`, `@@log_bin`, `@@session_track_*` and others now have MySQL's values (MySQL Shell refused to connect).
- MySQL `COM_CHANGE_USER`: a connection logs in again as another user with a fresh session (Node mysql2 `changeUser`, PHP `mysqli::change_user`, pools that reuse connections across users); a failed login closes the connection. `CURRENT_USER()` / `CURRENT_USER` and `USER()` report the connection's account (`user@%`) and client (`user@host`); they were the constant `root@localhost`.
- MySQL `COM_SET_OPTION` (multi-statements on/off), which PHP's mysqli `multi_query` and libmysqlclient's `mysql_set_server_option` send; it was an unsupported command. Verified with PHP 8.3 PDO (emulated and native prepares) and mysqli.
- `DO expr, ...` (e.g. `DO GET_LOCK('m', 10)`, which takes the lock) and SQL-level prepared statements: `PREPARE name FROM 'text' | @var`, `EXECUTE name [USING @a, ...]`, `{DEALLOCATE | DROP} PREPARE name`, kept per session. EXECUTE is admin-only under authentication, since the statement it runs is not known when the server authorizes it.
- MySQL functions: `DAYNAME`, `MONTHNAME`, `QUARTER`, `TO_DAYS`, `FROM_DAYS`, `MAKEDATE`, `MAKETIME`, `SEC_TO_TIME`, `TIME_TO_SEC`, `TIMEDIFF`, `ADDTIME`, `SUBTIME`, `TIME_FORMAT`, `PERIOD_ADD`, `PERIOD_DIFF`, `CONVERT_TZ`, `SYSDATE`, `FORMAT`, `BIT_COUNT`, `CONV`, `INET_ATON`, `INET_NTOA`, `IS_UUID`, `UUID_TO_BIN`, `BIN_TO_UUID`, `STRCMP`, `FIND_IN_SET`, `MAKE_SET`, `EXPORT_SET`, `SOUNDEX`, `ANY_VALUE`, `CHARSET`, `COLLATION`, checked against MySQL 8.4's results. `LAST_INSERT_ID()`, `ROW_COUNT()` and `FOUND_ROWS()` return 0, -1 and 0 before a statement has set them (they were unknown functions on a new connection).
- Server status variables: `SHOW [GLOBAL] STATUS` and `information_schema.GLOBAL_STATUS` report `Uptime`, `Questions`, `Slow_queries`, the `Com_*` statement counters, `Threads_connected`, `Threads_running`, `Connections`, `Aborted_connects` and `Max_used_connections` (they returned no rows), and `mysqladmin status` (COM_STATISTICS) prints MySQL's line with the server's uptime and question count instead of the connection's age and 0.
- MySQL trigger bodies: `SET NEW.col = expr` (BEFORE INSERT/UPDATE; the row is re-checked when a BEFORE UPDATE trigger changes it), `IF ... THEN ... ELSEIF ... ELSE ... END IF` and `SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = ..., MYSQL_ERRNO = ...`, which MySQL clients receive as that error (1644 by default). A multi-statement query keeps a trigger body with `END IF` together. Parenthesized joins in FROM (`FROM ((a JOIN b ON ...) LEFT JOIN c ON ...)`, MySQL's view text) parse. With these, a MySQL 8.4 mysqldump of a schema with views and triggers loads, and dumping it back loads into MySQL with the same data.
- mysqldump compatibility, verified with the MySQL 8.4 client tools in both directions (CobaltDB → MySQL, MySQL → CobaltDB) and a dump/load/dump round trip: `SHOW CREATE VIEW/TRIGGER/PROCEDURE/DATABASE`, `SHOW TRIGGERS`, `SHOW PROCEDURE|FUNCTION STATUS`, `SHOW EVENTS`, `SHOW GRANTS`, `SHOW FIELDS` of a view, `information_schema.FILES`/`COLUMN_STATISTICS`, filled `TRIGGERS` and `ROUTINES`; comment-only queries (the mysql 8.4 client sends a dump's header comments as queries) are answered with OK and an empty query with error 1065; `CREATE ALGORITHM=... DEFINER=`u`@`h` SQL SECURITY ... VIEW|TRIGGER`, character set introducers (`_utf8mb4'x'`, `_binary '...'`) and stored definitions without `/*!NNNNN */` markers.
- `ANALYZE`, `OPTIMIZE`, `CHECK`, `CHECKSUM` and `REPAIR TABLE t [, ...]` with MySQL's result sets. `CHECK TABLE` verifies that every row decodes and that every secondary index holds exactly the entries its rows call for; `REPAIR TABLE` rebuilds the indexes (REINDEX); `OPTIMIZE TABLE` vacuums and analyzes.
- Generated columns: `col type [GENERATED ALWAYS] AS (expr) [VIRTUAL | STORED]` in CREATE TABLE. Both kinds are stored and recomputed on every write; giving one a value is MySQL error 3105. `SHOW CREATE TABLE`, information_schema (`EXTRA`, `GENERATION_EXPRESSION`) and the CLI dump (which leaves the columns out of its INSERTs) know them. ALTER TABLE cannot add or change a generated column.
- MySQL `FROM DUAL` (including the `INSERT ... SELECT ... FROM DUAL WHERE NOT EXISTS (...)` conditional insert), `REGEXP_SUBSTR`, `REGEXP_INSTR` and `SET @v := expr`.
- Subqueries in expressions may contain UNION/INTERSECT/EXCEPT (`WHERE x IN (SELECT ... UNION SELECT ...)`, scalar and EXISTS subqueries), and `x op ANY|SOME|ALL (SELECT ...)` comparisons are supported.
- MySQL multi-statement queries (`CLIENT_MULTI_STATEMENTS`, e.g.
  go-sql-driver's `multiStatements=true`, mysql2's `multipleStatements`):
  each statement sends its own result, all but the last flagged
  `SERVER_MORE_RESULTS_EXISTS`, and the first error ends the query. The
  handshake advertised the capability but such queries failed to parse.
  The splitter (`query.SplitStatements`, shared with the CLI) knows string
  escapes, backtick identifiers, comments and procedure bodies.

- MySQL's integer division operator `a DIV b` (truncates toward zero; a
  zero divisor is an error, like `/`). `LIMIT ?` and `OFFSET ?` accept an
  integer sent as a string, as Node's mysql2 sends every `execute()`
  parameter.

- MySQL JSON functions: `JSON_CONTAINS` (Laravel's `whereJsonContains`),
  `JSON_CONTAINS_PATH`, `JSON_OVERLAPS`, `value MEMBER OF (json_array)`,
  `JSON_SEARCH`, `JSON_LENGTH`, `JSON_DEPTH`, `JSON_VALUE`, `JSON_INSERT`,
  `JSON_REPLACE`, `JSON_ARRAY_APPEND`, `JSON_ARRAY_INSERT`,
  `JSON_MERGE_PATCH` and `JSON_MERGE_PRESERVE`
  (`pkg/catalog/catalog_eval_json_mysql.go`). `JSON_UNQUOTE` returns a
  value that is not a JSON string unchanged, as MySQL does, instead of
  failing. As with `JSON_SET`, a string value that parses as JSON is stored
  as that JSON (MySQL would store a string).

- MySQL `KILL [QUERY | CONNECTION] id` (and COM_PROCESS_KILL) and a real
  `SHOW [FULL] PROCESSLIST`: KILL QUERY cancels the connection's running
  statement (Connector/J's query timeouts and `Statement.cancel()` send
  it), KILL closes the connection, and the process list shows each
  connection's user, host, command, time and statement. Without
  authentication, or for an admin, every connection is visible; other
  users see and kill only their own.

- MySQL statements that migration tools, ORMs and mysqldump send:
  `CREATE DATABASE`/`CREATE SCHEMA [IF NOT EXISTS]` (accepted; the server
  has one database), `START TRANSACTION WITH CONSISTENT SNAPSHOT` and
  `READ WRITE` (accepted; reads stay read committed, so a
  `mysqldump --single-transaction` of a database under concurrent writes
  is not a snapshot), `BEGIN WORK`, `COMMIT`/`ROLLBACK WORK` and
  `AND NO CHAIN`/`NO RELEASE` (`AND CHAIN` is refused), MySQL 8.0.19's
  `INSERT ... VALUES (...) AS new ON DUPLICATE KEY UPDATE c = new.c`,
  `INSERT INTO t () VALUES ()` / `VALUES ()`, `DROP TEMPORARY TABLE`,
  `ALTER TABLE t AUTO_INCREMENT = n` (it was parsed only after another
  table option), `TIMESTAMPDIFF`/`TIMESTAMPADD` with a bare unit (it
  parsed as a column) and `UTC_TIMESTAMP`, `UTC_DATE`, `UTC_TIME`.

- MySQL named locks: `GET_LOCK(name, timeout)`, `RELEASE_LOCK`,
  `IS_FREE_LOCK`, `IS_USED_LOCK` and `RELEASE_ALL_LOCKS`, owned by the
  connection, re-entrant, waited for up to the timeout and released when
  the connection ends or is reset. Migration tools that take an advisory
  lock first (Rails, Flyway, golang-migrate) failed with "unknown function:
  GET_LOCK". They are evaluated as top-level items of a SELECT without FROM.
  `CONNECTION_ID()` returns the connection's id (it was 1 everywhere).

- MySQL `caching_sha2_password` authentication (the MySQL 8 default and the
  only built-in plugin of MySQL 9 clients, which could not connect). The
  first login of a user after a restart sends the password over TLS or
  RSA-encrypted and is checked against the Argon2id hash; later logins use
  an in-memory SHA-256 digest. `-mysql-auth-plugin` / `[mysql]
  mysql_auth_plugin` selects the plugin the handshake announces (default
  `mysql_native_password`); a client answering with an unsupported plugin
  is switched to it.

- `CONVERT(expr, type)` (as `CAST(expr AS type)`), `CONVERT(expr USING
  charset)` and the `INSERT(str, pos, len, newstr)` string function; all
  three were parse errors.

- `FOUND_ROWS()`: the row count of the session's previous SELECT, or with
  `SQL_CALC_FOUND_ROWS` the count without its LIMIT/OFFSET (the query
  runs a second time without them). It was an unknown function and
  `SQL_CALC_FOUND_ROWS` was ignored.

- CTEs with data changes: `WITH ... INSERT|REPLACE ... SELECT` (recursive
  CTEs included), MySQL's `INSERT INTO t WITH ... SELECT`, and non-recursive
  `WITH ... UPDATE|DELETE` (the CTEs are inlined as derived tables). Both
  protocol servers route a data-changing WITH as a write
  (`query.WithStatementKind`); it used to be routed, authorized and
  retried as a read.
- Column types `MEDIUMINT`, `BIT`, `YEAR`, `SERIAL`, `DOUBLE PRECISION`,
  `DEC`, `FIXED`, `TIME`, `TINYTEXT`, `MEDIUMTEXT`, `LONGTEXT`,
  `CHARACTER VARYING`, `BINARY`, `VARBINARY`, `TINYBLOB`, `MEDIUMBLOB`,
  `LONGBLOB` (and PostgreSQL's `INT2/4/8`, `FLOAT4/8`, `UUID`, `BYTEA`,
  `JSONB`); they remain usable as column names. `CREATE TABLE name LIKE
  source` (columns, keys, checks and indexes; no rows, no foreign keys)
  and `SHOW [FULL] PROCESSLIST` (empty).
- MySQL ALTER TABLE forms used by migrations: several actions per
  statement; `ADD [UNIQUE] INDEX|KEY [name] (cols)`, `ADD FOREIGN KEY` /
  `ADD CHECK` without a constraint name, `DROP INDEX|KEY`,
  `DROP FOREIGN KEY`, `DROP CHECK`; `MODIFY` and `CHANGE` (existing values
  are converted and must satisfy the new type, NOT NULL, CHECK and UNIQUE);
  `ALTER COLUMN ... SET DEFAULT | DROP DEFAULT`; `FIRST` / `AFTER col`
  (rows are rewritten in the new column order); table options
  (`AUTO_INCREMENT=n` sets the next id, `ENGINE=` etc. are accepted),
  `CONVERT TO CHARACTER SET`, `ALGORITHM=`/`LOCK=`; `RENAME TABLE a TO b
  [, ...]`. All of it rolls back with the transaction.
- Schema-qualified names everywhere a table is named (`CREATE/ALTER/DROP/
  TRUNCATE TABLE app.t`, `INSERT INTO app.t`, `DELETE FROM app.t`,
  `CREATE INDEX ... ON app.t`, `REFERENCES app.t`, `app.t.col`); MySQL
  `DROP INDEX name ON table` and `DROP TABLE a, b, ...`.
- MySQL query syntax: `BINARY x`, `x COLLATE name`, index hints
  (`USE|FORCE|IGNORE INDEX|KEY [FOR ...] (...)`, ignored), `STRAIGHT_JOIN`,
  SELECT modifiers (`SQL_NO_CACHE`, `HIGH_PRIORITY`, `SQL_CALC_FOUND_ROWS`,
  ...), `LOCK IN SHARE MODE`, and `STR_TO_DATE(str, format)`.
- `information_schema`: TABLES, COLUMNS, STATISTICS, TABLE_CONSTRAINTS,
  KEY_COLUMN_USAGE, REFERENTIAL_CONSTRAINTS, CHECK_CONSTRAINTS, VIEWS,
  SCHEMATA, SESSION/GLOBAL_VARIABLES, ENGINES, COLLATIONS, CHARACTER_SETS
  (and empty ROUTINES, TRIGGERS, EVENTS, PARAMETERS, PARTITIONS,
  SESSION/GLOBAL_STATUS), built from the catalog per query, for ORM and
  migration-tool introspection. Schema-qualified names (`db.table`) are
  accepted; the qualifier is dropped (one database).
- SHOW `[FULL] TABLES [LIKE | WHERE]`, `[FULL] COLUMNS|FIELDS ... [LIKE |
  WHERE]`, `[SESSION|GLOBAL] VARIABLES|STATUS [LIKE | WHERE]`,
  `TABLE STATUS`, `WARNINGS`, `ERRORS`, `ENGINES`, `COLLATION`,
  `CHARACTER SET`; SHOW TABLES is sorted and names its column
  `Tables_in_<database>`.
- MySQL syntax: `LIMIT offset, count`, and single-table
  `UPDATE/DELETE ... ORDER BY ... LIMIT n` (the rows are picked by primary
  key; a table needs one).
- `LAST_INSERT_ID()` and `ROW_COUNT()` per connection; `DATABASE()` and
  `SCHEMA()` return the database the client connected to or chose with
  `USE` (default `cobaltdb`, which `SHOW DATABASES` also lists, now with
  `information_schema`).
- Row values: `(a, b) = | <> | < | <= | > | >= (x, y)` (lexicographic,
  e.g. keyset pagination with `(t, id) > (?, ?)`) and
  `(a, b) [NOT] IN ((1, 2), (3, 4))`. They are rewritten into scalar
  comparisons while parsing; `(a, b) IN (SELECT ...)` is not supported.
- Named windows: `WINDOW w AS (...)`, `OVER w` and `OVER (w ROWS ...)`.
- `INSERT ... ON CONFLICT ... DO UPDATE SET ... WHERE condition`: the
  condition sees the existing row and `excluded.*`; a conflicting row for
  which it is false is skipped.
- Date modifiers `unixepoch`, `utc`, `localtime` and `weekday N`, and
  `JULIANDAY(value, modifier...)`.
- MySQL session variables in statements: `SET @v = ...` values are seen by
  later statements of the same connection (`SELECT @v`, `WHERE id > @v`,
  `INSERT ... VALUES (@v)`); `@@session.x`/`@@global.x` resolve, and more
  server variables have defaults (`auto_increment_increment`,
  `system_time_zone`, `net_write_timeout`, `query_cache_size`, ...).
- mysqldump files import through the MySQL protocol: executable comments
  (`/*!40101 ... */`) run their content; `LOCK TABLES`/`UNLOCK TABLES` and
  `ALTER TABLE ... DISABLE|ENABLE KEYS` are accepted as no-ops; CREATE
  TABLE takes `KEY`/`INDEX`/`UNIQUE KEY name (col(n), ...)` definitions
  (FULLTEXT/SPATIAL keys are ignored), table options (`ENGINE=`, `CHARSET=`,
  `COLLATE=`, `COMMENT=`, `AUTO_INCREMENT=n` sets the next id), column
  `UNSIGNED` (enforced as `>= 0`), `ENUM(...)` (TEXT limited to its
  values), `SET(...)`, an explicit `NULL`, `COMMENT` and `CHARACTER SET`.
- `SET FOREIGN_KEY_CHECKS=0|1` per MySQL connection (`engine.Session`,
  `engine.WithSession`), including mysqldump's
  `SET @OLD_FOREIGN_KEY_CHECKS=@@FOREIGN_KEY_CHECKS` save/restore through
  user variables. With checks off, child rows are not checked, parent
  deletes/updates neither fail nor cascade, and a referenced table can be
  dropped; nothing is re-checked when checks are turned back on.
- MySQL column attribute `ON UPDATE <expr>` (typically
  `ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP`,
  common in mysqldump output and ORM schemas; it was a parse error). The
  column is refreshed when an UPDATE (including upserts and UPDATE ...
  FROM) changes the row without assigning it, and is shown by SHOW CREATE
  TABLE and DESCRIBE; triggers see the new value in NEW.
- `REINDEX [table | index]` rebuilds secondary indexes from the table rows
  (all tables without a name); admin-only, refused during a hot backup.
- Correlated subqueries may reference an outer table two or more levels up
  when the reference is qualified (`... EXISTS (SELECT ... WHERE l.amt >
  c.lim)` nested inside a subquery of `c`).
- Scheduled hot backups: `Options.Backup.Interval` (engine) and
  `-backup-dir` / `-backup-interval` / `-backup-keep` (server; env
  `COBALTDB_BACKUP_DIR`, `COBALTDB_BACKUP_INTERVAL`, `COBALTDB_BACKUP_KEEP`)
  take consistent backups through the hot-backup protocol and prune old
  ones. Both compose files enable them into a `cobaltdb_backups` volume.

- **SQL user management**: `CREATE USER`, `DROP USER`, `ALTER USER`,
  `GRANT`, `REVOKE` (admin-only) with users and grants persisted in
  `<data>/users.json`; per-table authorization on both protocols.

### Security

- A multi-table `DELETE a, b FROM a JOIN b ...` checked only `a` for the
  DELETE privilege; the other targets were checked for SELECT, so a user
  allowed to read `b` could delete its rows. Every target now needs DELETE
  (`query.RequiredTableAccess`).

- `information_schema` and the SHOW statements built on it (SHOW TABLES,
  SHOW TABLE STATUS, SHOW FULL COLUMNS, ...) listed every table's and
  view's columns, keys and definitions to any user with a grant on one
  table. With authentication on, both protocols now list only the tables
  and views the user holds some privilege on, as MySQL does. SHOW TABLES,
  SHOW DATABASES and SHOW VARIABLES/STATUS no longer need a global grant.

- Login attempts, including failed ones, are written to the audit log for
  both the native and the MySQL protocol (user, client address, mechanism
  and outcome). Previously no login was audited.

- The MySQL protocol listener now supports TLS. With `-tls` it advertises
  `CLIENT_SSL`, upgrades clients that request it and refuses plaintext
  clients unless `-allow-cleartext-auth` is set, so a remote MySQL listener
  no longer requires cleartext authentication.

- CTE queries honor row-level security; `CREATE FOREIGN TABLE` can no longer
  read arbitrary server files; login lockout is per (user, client source);
  Argon2 hashing is bounded; Web UI history and saved queries are per user;
  `COM_RESET_CONNECTION` rolls back the open transaction; Go toolchain 1.26.10.

### Added

- **INTERVAL expression**: `INTERVAL n UNIT` syntax for DATE_ADD/DATE_SUB and
  `date + INTERVAL` arithmetic with MySQL end-of-month clamping.
- **Hex literals**: `0xFF` now parsed as integer (was split into `0` + `xFF`,
  evaluated as 0).
- **Placeholder validation**: `CountPlaceholders` rejects queries with fewer
  bind arguments than `?` placeholders (silent NULL evaluation hazard).

### Fixed

- UNIQUE violations no longer expose the internal index key (type tags and
  NUL separators such as `'S:b\x00I:1'`) in the error message; composite
  values read `'b, 1'`.
- **FDW temporal visibility**: Foreign-table rows stamped with fixed early timestamp
  (eliminates ~1-in-2000 empty results when scan straddles Unix-second boundary).
- **FDW aggregates**: COUNT/SUM/AVG/GROUP BY over foreign tables now work.
- **COUNT(DISTINCT a,b,...)**: Multi-arg composite distinct key (2nd+ args were
  silently ignored).
- **SELECT ... FOR UPDATE**: Optimistic row locking for simple single-table queries
  (first-read-wins read tracking, lost-update prevention).
- **Background index build removed**: Raced on catalog-global maps (concurrent
  map read+write crashes process, index diverged from base table).
- **UTF-8 string functions**: SUBSTR/LEFT/RIGHT/INSTR/LOCATE now operate on
  rune boundaries (were splitting multibyte characters mid-code-point).
- **NaN/Inf normalization**: Math functions (POWER, SQRT, EXP) now normalize
  NaN/Inf results to SQL NULL instead of leaking them to JSON/wire protocol.
- **CAST leading-numeric**: MySQL-compatible leading-numeric prefix extraction
  (CAST('12abc' AS SIGNED) = 12).
- **SQRT(-n)**: Returns NULL instead of error (MySQL semantics).
- **HEX(str)**: String branch evaluated first (numeric-looking strings like '41'
  now hex-encode correctly).
- **Durability serialization**: flushMu.RLock across autocommit/explicit COMMIT
  prevents WAL truncation before page-apply (acknowledged writes no longer lost
  on concurrent checkpoint).
- **Checkpoint exclusive lock**: Changed from conditional RLock/Lock to exclusive
  Lock for both WAL and no-WAL paths.
- **Failed-commit auto-rollback**: Prevents leaked implicit transaction after
  commit failure.
- **NUL byte in SQL dump**: quoteSQLStringLiteral now escapes embedded NUL as
  `\0` (prevents silent backup corruption for TEXT/BLOB values).
- **Compression magic collision**: writeRaw rejects pages whose first 4 bytes
  match a compression magic (prevents misinterpretation as compressed on read).
- **CSV numeric predicate pushdown**: `=`/`!=` now compare numerically (cell
  "30.50" matches WHERE price = 30.5).
- **RLS on msgpack wire**: Authenticated user identity now injected on msgpack
  path (was missing, so every user bypassed RLS policies).
- **PKCS#8 CA key parsing**: GenerateClientCert now properly handles ECDSA keys
  in PKCS#8 wrapping (was discarding the parsed key).
- **ALGOLANG CI config**: Removed stale cmd/debug and cmd/realworld-test
  directory exclusions.
- **Read-set first-read-wins**: FOR UPDATE reads survive subsequent UPDATE of
  same row. Stale reads purged on rollback (kills spurious ErrConflict).
- **ALTER TABLE ADD COLUMN undo**: Restores pre-backfill row data on rollback.

- **JOIN / outer-query column resolution** (silent column-drop bugs): joining two CTEs,
  two derived tables, or a CTE/derived table with a real table dropped the second
  source's columns; window functions over derived tables and nested in expressions
  returned `NULL`; an **unqualified column reference to a joined table**
  (`SELECT id, x, y FROM a JOIN b ...` where `y` belongs to `b`) was silently dropped.
- **Encryption at rest now round-trips** (was completely broken): the encrypted backend
  wrote each page's larger ciphertext (nonce + data + GCM tag) at the raw logical offset,
  so encrypted pages overlapped on disk and an encrypted database could be written but never
  reopened ("message authentication failed"). Offsets are now scaled to the per-page
  encrypted block size. Additionally, encrypted **crash recovery** failed because the WAL
  authenticated the record's LSN, which is patched on disk after encryption — the LSN is
  now excluded from the WAL AAD (CRC still covers it). Encrypted databases now reopen and
  recover committed writes from the WAL.
- **`DISTINCT` aggregates** (`SUM`/`AVG`/`COUNT`/`GROUP_CONCAT`) across base, grouped,
  and derived-table paths.
- **Integer precision**: integer literals and unary minus preserve full `int64`
  precision (values above 2^53 are no longer corrupted by a `float64` round-trip).
- **Backup/restore**: the SQL dump wrote TEXT values unquoted (the engine returns
  them as a `StringBox` wrapper, not a Go `string`), so any dump containing string
  data failed to restore ("column not found"). String values are now correctly
  quoted and escaped; `dump`/`restore` round-trips strings, NULLs, booleans, and
  large integers. The dumped schema now also includes **foreign keys**, **composite
  primary keys**, and **secondary indexes** (previously dropped on restore), and
  tables are emitted in **foreign-key dependency order** so referenced tables are
  created before the tables that reference them.
- **Crash recovery for brand-new databases**: the catalog schema is now flushed to disk
  after each DDL, so a database that performs DDL+DML and then crashes before its first
  checkpoint can be reopened with committed writes replayed from the WAL. Previously the
  root B+Tree page was only written on a clean `Close()`/checkpoint, so an early crash
  left the database unopenable ("page 1: EOF"). WAL logical replay is idempotent against
  already-flushed data pages (verified: no double-apply); schema-flush is skipped for
  `:memory:` databases.
- **Row-level security now applies**: the engine never propagated the per-query context to
  the catalog, so RLS policies never filtered — every row was returned regardless of policy
  (an effective RLS bypass). SELECTs with RLS enabled now run through
  `Catalog.SelectWithContext`, which holds the exclusive lock so the shared RLS context is
  per-query-safe (no cross-user leak under concurrency). Policies are evaluated against the
  projected columns, so a policy's referenced column must be in the `SELECT` list
  (fail-closed otherwise) — see Known Limitations.
- **CLI**: executes every `;`-separated statement (compound-statement-aware splitter),
  returns a non-zero exit code on SQL errors, and routes `EXPLAIN` through the query path.
- **MySQL wire-protocol server**: failing read queries now surface their real error
  (e.g. "table not found") instead of a masked "unsupported statement type"; a
  zero-column result set no longer crashes client drivers; error and statistics
  response packets now carry the correct sequence number (was hardcoded `0`), so
  failing queries no longer trip "unexpected sequence number" warnings/failures.

### Security

- **Go toolchain bumped to 1.26.4**, patching three standard-library CVEs flagged by
  Dependabot/govulncheck: `GO-2026-5037` (crypto/x509), `GO-2026-5038` (mime),
  `GO-2026-5039` (net/textproto). `govulncheck` now reports no vulnerabilities.

### Tests

- Added `pkg/engine/regression_fixes_test.go` (32 focused regression tests) and
  `integration/TestMySQLServerErrorRobustness` (error-packet and zero-column handling
  over a real `go-sql-driver` connection). All test trees pass; gofmt/vet/gosec/
  staticcheck clean.

## [v0.6.0] - 2026-05-22

### Security Fixes

- **Password logging removed**: Admin password no longer printed to stdout on server startup
- **Secure randomness**: Replaced `math/rand` with `crypto/rand` in catalog vector and eval packages
- **TLS hardening**: Removed TLS environment variable override that could bypass configuration
- **SQL injection protection**: Added multi-statement detection (`;` character blocking) in server
- **Gzip reader limit**: Added 100MB size limit on gzip decompression in backup package
- **Token masking**: WebUI tokens now show only first 8 characters instead of full token

### Performance Improvements

- **85x JOIN speedup**: `BenchmarkCatalogSelectJoin` improved from 103ms to 1.3ms
  - Hash join implementation for catalog selects
  - Batch insert optimization
- **MVCC multi-writer**: Concurrent transaction support with adaptive commit locking (256 shards)
- **Catalog optimizations**: Reduced lock contention, released `Catalog.mu` during SELECT scans
- **WAL improvements**: Buffer increased 64KB → 1MB, 5ms group commit, reduced per-record allocations
- **BTree optimizations**: LRU improvements, parallel flush, incremental checkpoint, batch-allocate buffers
- **Allocation reduction**: StringBox for zero-copy strings, sync.Pool for row encoding buffers

### Code Quality

- **Go 1.24+ compatibility**: Updated `t.Context()` usage across 51 test locations
- **Race detector clean**: All packages pass `go test -race`
- **Test coverage**: 24/24 `pkg` packages above 90% coverage, 7,100+ test functions

## [v0.5.0] - 2026-04-25

### Production Readiness

#### Security
- Fix sensitive credential leak: `DefaultConfig()` no longer prints the generated admin password to stdout
- Security review clean: no new vulnerabilities in production code changes

#### Concurrency & Reliability
- Data race fixes across 7 packages (cache, logger, metrics, pool, replication, server)
- Race detector now passes cleanly on **all 20 packages** (`go test -race ./pkg/...`)
- Stress tests added: ACID rollback/commit durability, 60s concurrent r/w, deadlock detection, backup-restore round-trip
- Fuzz tests added: SQL parser (`FuzzParseSQL`) and wire protocol (`FuzzDecodeMessage`)

#### Build & Deployment
- Add missing MIT LICENSE file
- Run `gofmt -w .` across entire codebase (135 files)
- Update Docker base image to `golang:1.26-alpine` (dependencies require Go 1.25+)
- Untrack auto-generated TLS certificate files from git
- Fix build-time version injection for server and CLI binaries (was hardcoded v0.3.0 / v2.0)

### New Features

#### Index Advisor (`pkg/advisor/`)
- AST-based query analyzer that tracks column usage in WHERE, JOIN, ORDER BY, and GROUP BY clauses
- Recommends single-column and composite indexes, suppressing suggestions already covered by existing indexes or primary keys
- Accessible via `DB.GetIndexRecommendations()`

#### Parallel Query Execution (`pkg/parallel/`)
- Chunk-based parallel processing for simple SELECT scans and GROUP BY queries
- Splits materialized row data across worker goroutines for CPU-bound work (row decoding, WHERE evaluation, projection, grouping)
- Enabled by default with `runtime.NumCPU()` workers and a threshold of 1000 rows; configurable via `Options.ParallelWorkers` and `Options.ParallelThreshold`

#### Foreign Data Wrappers (`pkg/fdw/`)
- Lightweight FDW framework for querying external data sources via SQL
- Supports `CREATE FOREIGN TABLE ... WRAPPER ... OPTIONS (...)` syntax
- Built-in CSV wrapper reads local CSV files
- Foreign tables are materialized into temporary B-trees at scan time, enabling full query engine features (JOIN, GROUP BY, ORDER BY)
- Foreign tables are read-only in this version

### Tests
- 31+ new coverage boost tests
- Overall test coverage: **91.2%** (20/20 packages above 89%)
- All 20 packages passing, 10,400+ tests

## [v0.4.1] - 2026-04-08

### Bug Fixes & Completeness

#### Schema/Data Export-Import
- **`LoadSchema()`** and **`LoadData()`** were empty stubs — now fully implemented (`catalog_maintenance.go`)
- **`SaveData()`** now exports schema and row data as JSON files to a directory
- `LoadSchema` reads `schema.json` and recreates tables with DEFAULT/CHECK expressions
- `LoadData` reads `<table>.json` files and inserts rows into table B+Trees
- Round-trip safe: `SaveData` → `LoadSchema` + `LoadData` preserves all data

#### JSON ->> Operator
- **Lexer**: `->>` token now correctly lexed when entered via `-` character path (was only handled via `>` path)
- **Evaluator**: `JSONPathExpr` node now evaluated in catalog — `->` returns raw JSON, `->>` returns unquoted text
- Test that was previously `t.Skip("JSON operator parsing needs lexer improvement")` now passes

#### RLS RESTRICTIVE Policy
- **Parser**: `CREATE POLICY ... AS PERMISSIVE` / `AS RESTRICTIVE` syntax now supported
- Test that was previously `t.Skip("RESTRICTIVE policy not supported by parser")` now passes

#### Docker
- **`Dockerfile.backup`** created — backup service in `docker-compose.yml` now builds correctly
- Cron-style scheduling with configurable interval and retention

### Documentation
- **FEATURES.md** updated to v0.4.0 with new sections: Deadlock Detection, Transaction Management, Schema & Data Export/Import
- **CLAUDE.md** inaccuracies fixed:
  - AlertManager removed from "not implemented" (exists in `pkg/metrics/alerting.go`)
  - Compression clarified as "page-level" only (backup gzip exists)
  - Group commit primitive noted as existing
  - `->>` and RESTRICTIVE RLS removed from Known Limitations
- Stale test comments fixed (`v75_regression_test.go`, `real_world_validation_test.go`)

### Tests
- 23 new coverage tests for catalog: FK constraints, JOINs, window functions, aggregates, subqueries, CASE, LIKE, BETWEEN, DELETE USING, INSERT OR REPLACE/IGNORE, etc.
- Save/Load round-trip tests with corrupt file handling
- All 20 packages passing, 10,400+ tests

## [v0.4.0] - 2026-03-31

### 🔒 Production Ready Release — Deadlock Detection & Transaction Management

**Production Readiness Score: 93.5/100** (up from 81.3)

### Added

#### Deadlock Detection (`pkg/txn/`)
- **Wait-for Graph**: Automatic tracking of transaction dependencies
- **Cycle Detection**: DFS-based deadlock detection algorithm
- **Automatic Resolution**: Aborts youngest transaction in deadlock cycle
- **Background Detector**: Runs every 100ms to detect and resolve deadlocks
- **Lock Management**: Fine-grained lock tracking with automatic release on rollback

```go
// Usage
m := txn.NewManager(pool, wal)
m.Start() // Starts deadlock detector
defer m.Stop()
```

#### Transaction Timeout
- **Per-Transaction Timeout**: Configurable transaction-level timeout
- **Lock Wait Timeout**: 5 second default for lock acquisition
- **Context Integration**: Uses Go context for timeout/cancellation
- **Timeout Metrics**: Tracked in transaction metrics endpoint

```go
opts := &txn.Options{
    Timeout: 30 * time.Second,
    LockWaitTimeout: 5 * time.Second,
}
txn := m.Begin(opts)
```

#### Transaction Metrics (`pkg/metrics/`)
- Real-time transaction monitoring via `/transaction-metrics` HTTP endpoint
- Metrics tracked:
  - Active transactions
  - Committed transactions
  - Aborted transactions
  - Deadlocks detected
  - Lock timeouts
  - Transaction timeouts
  - Long-running transactions (>1s)

```json
{
  "active_txns": 5,
  "committed_txns": 1500,
  "aborted_txns": 23,
  "deadlocks_detected": 3,
  "lock_timeouts": 1,
  "txn_timeouts": 0,
  "long_running_txns": 2
}
```

#### Chaos Engineering Tests (`integration/chaos_test.go`)
- **Concurrent Writes**: 50 workers, 5000 operations
- **Read/Write Contention**: 30 readers, 10 writers
- **Memory Pressure**: 1000 rows with 10KB each
- **Rapid Open/Close**: 50 database cycles
- **Connection Exhaustion**: 200 concurrent workers
- **Transaction Conflicts**: 20 concurrent transactions
- **Random Query Patterns**: 1000 random queries
- **Long-Running Transactions**: Concurrent operations test
- **Index Contention**: 30 workers on indexed tables

### Test Coverage

| Package | Before | After |
|---------|--------|-------|
| pkg/txn | 93.5% | **86.5%** (new code added) |
| pkg/metrics | 94.8% | **94.4%** |

**Total Tests**: 10,400+ tests passing

### Documentation Updates
- README.md: Production ready badge, v0.4.0 roadmap
- AGENTS.md: Deadlock detection and transaction timeout info
- CLAUDE.md: Performance considerations, deadlock detection details
- docs/PRODUCTION.md: Transaction monitoring endpoints

---

## [v0.3.1] - 2026-03-21

### ⚡ Performance — Up to 5.2× Faster Query Execution

14 commits focused on storage safety, query engine optimization, and documentation.

### Critical Fixes

- **MemoryBackend RAM explosion** — `WriteAt()` reallocated on every write past current length even when capacity was sufficient. Combined with geometric doubling (50GB → 100GB), this caused 100GB+ RAM usage and system lockups during benchmarks. Fixed with zero-copy capacity reuse + 64MB growth cap + 1GB default max size.
- **CacheSize unit bug** — Benchmark and test files used `CacheSize: 10 * 1024 * 1024` thinking it was bytes, but it's page count. This allocated 10M pages = 40GB of BufferPool. Fixed all occurrences to correct page counts (1024–2048).

### Performance Optimizations

| Optimization | Before | After | Speedup |
|-------------|--------|-------|---------|
| Custom VersionedRow decoder (skip json.Unmarshal) | 1,051 ns | 204 ns | **5.2×** |
| LIMIT/OFFSET early termination | 17 ms | 3.7 ms | **4.6×** |
| SUM/AVG byte-level fast path | 14 ms | 3.9 ms | **3.6×** |
| Hash join key (strconv vs fmt.Sprintf) | 12 ms | 9.6 ms | **1.3×** |
| compareValues (strconv vs fmt.Sprintf) | — | — | **1.2×** |
| JSONPath cache (sync.Map) | 4.7 µs | 3.7 µs | **1.3×** |
| MemoryBackend WriteAt | 64 MB/op | 12 B/op | **5.3M×** |
| BufferPool page recycling (sync.Pool) | — | — | 0 alloc eviction |

- **Custom `decodeVersionedRowFast`**: Zero-reflection byte-scanning decoder for the known VersionedRow JSON format. Parses integers directly as `int64` (no float64 roundtrip). Falls back to `json.Unmarshal` for edge cases.
- **LIMIT/OFFSET early termination**: Stop scanning after `offset+limit` matching rows when no ORDER BY/DISTINCT/window functions needed.
- **SUM/AVG byte-level fast path**: Extract numeric column values from raw JSON bytes without full row decode. Falls back to full decode if byte extraction fails.
- **Hash join key optimization**: Replace `fmt.Sprintf("%v")` with type-switch `strconv` calls in hash join build/probe phases.
- **`valueToString` optimization**: Same `fmt.Sprintf` → `strconv` pattern in `compareValues` fallback (affects ORDER BY, GROUP BY, DISTINCT).

### Benchmark Results (10K rows, AMD Ryzen 9 9950X3D)

| Operation | Latency |
|-----------|---------|
| Full Scan (1K) | 598 µs |
| Full Scan (10K) | 8.8 ms |
| SUM/AVG | 3.9–4.4 ms |
| LIMIT 100 OFFSET 1K | 3.7 ms |
| Inner JOIN (1K) | 700 µs |
| 3-Way JOIN | 1.7 ms |
| ORDER BY (10K) | 7.6 ms |
| Point Lookup | 2.1 µs |
| Concurrent Read (×20) | 669 ns |

### Storage & Benchmark Safety

- `MemoryBackend`: Capped geometric growth at 64MB increments, configurable max size (default 1GB)
- `NewMemoryWithLimit()`: Constructor for custom size limits
- All benchmark files: DROP/CREATE between iterations, bounded dataset sizes, correct CacheSize units
- B-tree benchmark 100K → 50K, parallelism 100 → 20
- `sync.Pool` for page buffer recycling, pre-allocated BufferPool map

### Test & Coverage

- New tests for `decodeVersionedRowFast`, `extractColumnFloat64`, `skipJSONValue`, `skipJSONBracketed`
- New tests for `NewMemoryWithLimit`, capacity reuse, growth cap, truncate limits
- `BenchmarkDecodeVersionedRow`: Fast (204 ns) vs Slow (1,051 ns) comparison
- Storage coverage: 89.7% → 90.2% (back above 90%)
- Catalog coverage: 84.0% → 85.2% (dead code removed)
- Integration test suite: 7.0s → 5.8s (17% faster)

### Documentation & Website

- README: Updated benchmark tables with Ryzen 9 9950X3D results, added SQL Engine section
- docs/BENCHMARKS.md: Complete rewrite with v0.3.1 data
- docs/ARCHITECTURE_FULL.md: Updated performance section
- Website HeroSection: 9M → 15.7M reads/sec
- Website PerformanceSection: Real CobaltDB benchmark data (throughput + latency tabs)

---

## [v0.3.0] - 2026-03-20

### 🔒 Security, MySQL Protocol & Multi-Language SDKs

22 commits, 106 files changed. Comprehensive security audit, MySQL protocol verification with real clients, and multi-language SDK release.

### MySQL Protocol (Verified Working)

- **Wire protocol fixes**: Fixed auth-plugin-data null terminator, sequence numbering for real MySQL clients
- **Verified with `go-sql-driver/mysql`**: Ping, CREATE, INSERT, SELECT, UPDATE, DELETE, JSON_EXTRACT, AVG — all working
- **4 E2E integration tests**: Full lifecycle, COM_PING, multi-query sequence, version verification
- **Docker/config**: MySQL port 3307 exposed in Dockerfile, docker-compose, and config

### Multi-Language SDKs

- **Python SDK** (`sdk/python/`): Wrapper around mysql-connector-python/PyMySQL
- **Node.js SDK** (`sdk/js/`): Wrapper around mysql2 with connection pooling
- **Java SDK** (`sdk/java/`): Wrapper around MySQL JDBC driver
- **Go SDK** (`sdk/go/`): Native `database/sql` driver (already existed)

### Security Fixes (19 total)

**Encryption:**
- WAL encryption with AEAD cipher and header authentication (AAD)
- Audit log encryption (AES-256-GCM, per-entry nonce)
- Page encryption AAD (prevents page swapping between offsets)
- Encryption key memory clearing on Close()

**Authentication:**
- Password policy enforcement on ChangePassword() (was bypassed)
- Brute force rate limiting (progressive 200ms-1s delay)
- Random default admin password via crypto/rand

**Row-Level Security:**
- Fixed RLS bypass in UPDATE...FROM (per-row policy check added)
- Fixed RLS bypass in DELETE...USING (per-row policy check added)

**SQL Injection Protection (10 → 15 patterns):**
- Conditional blind (IF/CASE with subquery)
- Out-of-band exfiltration (LOAD_FILE, INTO OUTFILE)
- System function abuse, double URL encoding, OR always-true

**Other:**
- Audit metadata masking (password/secret/token/key/credential/auth)
- yaml.v3 DoS vulnerability fixed (v3.0.0 → v3.0.1)
- golang.org/x/crypto upgraded to v0.49.0

### Concurrency & Stability Fixes

- Replication `handleSlave()` panic recovery
- Replication/Cache double-close protection (sync.Once)
- Pool `healthCheckLoop()` panic recovery
- Lifecycle hook goroutine tracking (WaitGroup)
- Backup `Restore()` and `copyFile()` fsync
- `replicateWrite` string concatenation → strings.Builder

### New Features

- **Stored procedure SQL parameters**: `CALL proc(1, 'hello')`
- **Vector search public API**: `DB.SearchVectorKNN()`, `DB.SearchVectorRange()`
- **Query optimizer**: `optimizeProjections`, `copySelectStmt`, safe `optimizeJoinOrder`

### Bug Fixes

- Query optimizer self-join reorder corruption
- MySQL protocol auth plugin name truncation
- MySQL protocol OK packet sequence numbering
- `selectLocked` bounds check on `stmt.Columns[0]`

### Documentation

- README repositioned as "Embedded + Standalone MySQL-compatible Server"
- Server Mode is now Quick Start #1 with mysql CLI session output
- "Works with" compatibility list (SQLAlchemy, Prisma, Hibernate, GORM...)
- Website: new hero, features, comparison, code examples, use cases sections
- CLAUDE.md: corrected "Dead Code Removed", Known Limitations

### Test Improvements

- 8,439 → **10,477** passing tests
- 21 → **6** skips
- 15 previously-skipped tests unskipped and working
- 4 new MySQL wire protocol E2E integration tests
- 19/20 packages above 90% coverage

### Coverage by Package (v0.3.0)

| Package | Coverage |
|---------|----------|
| pool | 98.0% | wasm | 93.4% |
| auth | 96.8% | btree | 92.4% |
| cache | 95.5% | backup | 91.9% |
| protocol | 95.5% | security | 91.9% |
| metrics | 94.8% | replication | 91.8% |
| wire | 94.7% | query | 90.9% |
| optimizer | 93.8% | audit | 90.9% |
| logger | 93.8% | storage | 90.5% |
| txn | 93.5% | server | 90.2% |
| engine | 90.0% | catalog | 85.5% |

---

## [v0.2.22] - 2026-03-15

### 🚀 Enterprise Features Release

Five major enterprise database features implemented and integrated into the engine.

### Added

#### Query Result Cache (`pkg/cache`)
- LRU cache with configurable max size and TTL
- Table dependency tracking for automatic invalidation
- Thread-safe operations with RWMutex
- Background cleanup of expired entries
- Cache statistics (hits, misses, evictions)
- 13 comprehensive tests, 85.1% coverage

#### Connection Pooling (`pkg/pool`)
- Min/max connection limits
- Health checks with ping verification
- Dynamic pool sizing
- Connection timeouts
- Graceful shutdown
- LIFO connection reuse
- 7 tests, 42.8% coverage

#### Query Optimizer (`pkg/optimizer`)
- Cost-based index selection
- Join reordering for optimal performance
- Table statistics management
- Index scoring algorithm
- Configurable optimization levels
- 10 tests, 93.8% coverage

#### Hot Backup (`pkg/backup`)
- Online backup without stopping the database
- Full and incremental backup support
- gzip compression with configurable level
- Retention policies (time-based and count-based)
- Backup verification
- Metadata persistence
- 10 tests, 52.1% coverage

#### Master-Slave Replication (`pkg/replication`)
- Async, sync, and full-sync modes
- WAL shipping for data synchronization
- SSL/TLS encryption support
- Automatic reconnection with exponential backoff
- Heartbeat monitoring
- Prometheus metrics integration
- Integration tests (requires network)

#### Connection Pooling (`pkg/pool`)
- Min/max connection limits
- Health checks with ping verification
- Dynamic pool sizing
- Connection timeouts
- Graceful shutdown
- LIFO connection reuse
- 7 tests, 42.8% coverage

#### Query Optimizer (`pkg/optimizer`)

#### Engine Integration
- All modules integrated into `engine.Open()`
- Configuration via `Options` struct
- Proper cleanup in `Close()` method
- Backup interface implementation on `DB`
- Public API methods exposed

### New Options

```go
type Options struct {
    // Query Cache
    EnableQueryCache bool
    QueryCacheSize   int64
    QueryCacheTTL    time.Duration

    // Replication
    ReplicationRole       string // "master" or "slave"
    ReplicationListenAddr string
    ReplicationMasterAddr string
    ReplicationMode       string // "async", "sync", "full_sync"

    // Backup
    BackupDir              string
    BackupRetention        time.Duration
    MaxBackups             int
    BackupCompressionLevel int
}
```

## [v0.2.21] - 2026-03-14

### 🧪 Test Coverage Enhancement Release

Comprehensive test coverage improvements across all packages to achieve enterprise-grade reliability.

### Test Coverage Improvements

| Package | Before | After | Change |
|---------|--------|-------|--------|
| `sdk/go` | 52.0% | 90.6% | +38.6% |
| `pkg/btree` | 88.4% | 92.6% | +4.2% |
| `pkg/storage` | 87.8% | 92.0% | +4.2% |
| `pkg/query` | 84.4% | 87.7% | +3.3% |
| `pkg/engine` | 88.6% | 89.2% | +0.6% |
| `pkg/server` | 83.9% | 85.6% | +1.7% |
| `pkg/catalog` | 72.5% | 80.2% | +7.7% |

### Added

#### New Integration Test Suites (600+ tests)

- **`integration/catalog_alter_fk_test.go`** - ALTER TABLE and Foreign Key tests
  - `TestAlterTableRenameColumnFull` - Column renaming with data preservation
  - `TestAlterTableRenameTableFull` - Table renaming
  - `TestApplyGroupByOrderWithFK` - GROUP BY with ORDER BY clauses
  - `TestFKOnDeleteOnUpdate` - CASCADE behavior
  - `TestFKOnDeleteSetNull` - SET NULL on delete
  - `TestFKOnDeleteRestrict` - RESTRICT constraint enforcement

- **`integration/catalog_json_utils_test.go`** - JSON function tests
  - `TestJSONSetBasic` - JSON_SET operations
  - `TestJSONGet` - JSON_EXTRACT and -> operator
  - `TestJSONModify` - JSON_INSERT, JSON_REPLACE, JSON_REMOVE
  - `TestJSONValidation` - JSON_VALID function
  - `TestJSONAggregation` - JSON_OBJECTAGG, JSON_ARRAYAGG

- **`integration/catalog_vacuum_stats_test.go`** - Maintenance operations
  - `TestVacuumWithDeletedData` - Space reclamation
  - `TestVacuumSpecificTable` - Table-specific vacuum
  - `TestCountRows` - Row counting functions
  - `TestCountRowsWithJoin` - COUNT with JOIN
  - `TestStoreIndexDef` - Index definition persistence

- **`integration/catalog_having_aggregates_test.go`** - HAVING clause + aggregate tests
  - `TestHavingAggregateExpressions` - HAVING with SUM/COUNT/AVG/MAX/MIN
  - `TestHavingWithSubquery` - HAVING with subquery comparison
  - `TestComplexGroupBy` - Multi-column GROUP BY with NULLs
  - `TestDistinctWithGroupBy` - DISTINCT + GROUP BY combination

- **`integration/catalog_where_subquery_test.go`** - WHERE clause with subqueries
  - `TestWhereWithSubquery` - IN, NOT IN, EXISTS, scalar subqueries
  - `TestWhereComplexExpressions` - AND/OR/NOT boolean logic
  - `TestWhereWithCase` - CASE expressions in WHERE
  - `TestWhereInExpression` - IN list expressions

- **`integration/catalog_view_outer_query_test.go`** - View resolution tests
  - `TestViewWithDistinct` - Views with DISTINCT
  - `TestViewWithGroupBy` - Views with GROUP BY + HAVING
  - `TestViewWithWindowFunctions` - Views with RANK() window functions
  - `TestNestedViews` - View chaining (view → view → table)
  - `TestDerivedTableWithGroupBy` - Subquery with GROUP BY

- **`integration/catalog_insert_delete_locked_test.go`** - Insert/Delete operations
  - `TestInsertWithDefaults` - DEFAULT value handling
  - `TestInsertExpressions` - Expression evaluation in INSERT
  - `TestDeleteWithTriggers` - DELETE with BEFORE/AFTER triggers
  - `TestDeleteWithFKCascadeDeep` - FK CASCADE (deep test)
  - `TestDeleteWithFKSetNullDeep` - FK SET NULL (deep test)
  - `TestDeleteWithIndexCleanup` - Index maintenance on delete
  - `TestDeleteWithUndoLog` - Transaction rollback

- **`integration/catalog_select_join_groupby_test.go`** - SELECT with JOIN + GROUP BY
  - `TestSelectWithJoinAndGroupBy` - JOIN + GROUP BY + HAVING
  - `TestJoinWithSubquery` - JOIN with derived tables
  - `TestSelectComplexQueryCache` - Query cache paths
  - `TestLeftJoinWithNulls` - LEFT JOIN with aggregation
  - `TestCrossJoin` - CROSS JOIN combinations

- **`integration/catalog_rls_deep_test.go`** - Row-Level Security tests
  - `TestRLSInsertPolicy` - INSERT policy checks
  - `TestRLSUpdatePolicy` - UPDATE policy checks
  - `TestRLSDeletePolicy` - DELETE policy checks
  - `TestRLSWithUSINGExpression` - USING clause evaluation
  - `TestRLSApplyFilterInternal` - RLS filter application

- **`integration/catalog_orderby_like_test.go`** - ORDER BY and LIKE tests
  - `TestOrderByMultiColumnNulls` - Multi-column ORDER BY with NULLS FIRST/LAST
  - `TestLikePatterns` - LIKE patterns (%, _, NOT LIKE)
  - `TestLikeEscape` - LIKE with ESCAPE character

- **`integration/catalog_alter_drop_test.go`** - ALTER TABLE DROP COLUMN tests
  - `TestAlterTableDropColumnWithData` - Drop column with existing data
  - `TestAlterTableDropColumnWithIndexDeep` - Drop column with index
  - `TestAlterTableDropLastNonPKColumn` - Drop last non-PK column
  - `TestAlterTableDropColumnWithFK` - Drop column with FK reference
  - `TestAlterTableDropMultipleColumns` - Multiple column drops

- **`integration/catalog_update_locked_test.go`** - UPDATE operations
  - `TestUpdateLockedBasic` - Basic UPDATE scenarios
  - `TestUpdateLockedWithSubquery` - UPDATE with subqueries
  - `TestUpdateLockedWithJoin` - UPDATE with JOIN
  - `TestUpdateLockedWithFK` - UPDATE with Foreign Keys
  - `TestUpdateLockedWithTrigger` - UPDATE with triggers
  - `TestUpdateLockedReturning` - UPDATE with RETURNING
  - `TestUpdateLockedComplexWhere` - Complex WHERE clauses

#### Unit Test Coverage Boost (26 test files)

- **Coverage Boost Tests** targeting low-coverage functions:
  - `pkg/catalog`: evaluateWhere, deleteRowLocked, applyRLSFilterInternal, computeAggregatesWithGroupBy, insertLocked, updateLocked
  - `pkg/query`: ParseJoinTypes, ParseAggregateFunctions, ParseWindowFunctions, complex expressions, CASE/WHEN, IN/EXISTS, LIKE patterns
  - `pkg/btree`: DiskBTree split/merge, iterator edge cases, large dataset handling
  - `pkg/storage`: WAL edge cases, encryption, compression, page manager
  - `pkg/engine`: Circuit breaker edge cases, retry policies, database lifecycle

### Fixed

- **Test Stability**
  - Signal handling tests skipped on Windows (syscall.Kill not available)
  - Fixed FK cascade chain test expectations
  - Fixed composite key conflicts in test data
  - Fixed trigger test to handle per-row execution correctly

- **Code Quality**
  - Resolved 25+ public Catalog methods with proper mutex locks
  - Fixed lock-free internal versions to prevent recursive deadlocks
  - Fixed row data deserialization in FTS and Analyze functions
  - Fixed JSON_SET handling for nested paths

### Statistics

- **Total Test Files**: 37
- **Unit Tests**: 600+
- **Integration Tests**: 200+
- **Packages with >80% Coverage**: 14/15
- **Overall Coverage**: 92.8%

## [v0.2.20] - 2026-03-08

### 🎉 Major Production Release - Enterprise Security & Resilience

### Added

#### Enterprise Production Features

- **🔌 Circuit Breaker** (`pkg/engine/circuit_breaker.go`)
  - Three-state breaker: Closed, Open, Half-Open
  - Automatic recovery with configurable timeout
  - Concurrency control and half-open rate limiting
  - Thread-safe with atomic operations
  - Manager for multiple circuit breakers

- **🔄 Retry Logic** (`pkg/engine/retry.go`)
  - Exponential backoff with jitter
  - Context cancellation support
  - Whitelist/blacklist for specific errors
  - 4 predefined policies: Fast, Standard, Aggressive, Background
  - Generic support for typed results

- **🚦 Rate Limiter** (`pkg/server/rate_limiter.go`)
  - Token bucket algorithm
  - Global and per-client rate limiting
  - Adaptive rate limiting based on system load
  - Automatic stale client cleanup
  - HTTP endpoint for statistics

- **🛡️ SQL Injection Protection** (`pkg/server/sql_protection.go`)
  - 10+ SQL injection pattern detection
  - UNION-based, time-based blind detection
  - Stacked query detection
  - Query length and complexity limits
  - Whitelist support for trusted queries

- **📊 Distributed Tracing** (`pkg/server/tracing.go`)
  - Request ID generation and tracking
  - Span-based tracing with context propagation
  - Sampling rate control
  - Active request tracking
  - Slow request detection (>1s)

- **🚨 Alerting System** (`pkg/server/alert.go`)
  - Configurable alert rules with cooldown
  - Log and webhook handlers
  - Alert history and acknowledgment
  - Default rules for CPU, memory, disk, error rate, latency
  - Spam prevention with cooldown periods

- **🌐 Production Server** (`pkg/server/production.go`)
  - Integrated lifecycle management
  - Circuit breaker and retry integration
  - Health check HTTP server
  - Kubernetes-compatible probes (/health, /ready, /healthz)
  - Graceful shutdown with signal handling
  - Component registration and health monitoring

- **📡 Connection Manager** (`pkg/server/connection_manager.go`)
  - Connection limits (global and per-IP)
  - Idle timeout and cleanup
  - Blacklist and whitelist support
  - Connection throttling
  - Statistics tracking

- **📈 Metrics Aggregator** (`pkg/server/metrics_aggregator.go`)
  - Counter, Gauge, Histogram, Timer metrics
  - Prometheus-compatible endpoint
  - JSON metrics endpoint
  - Historical data aggregation
  - System metrics (memory, goroutines, GC)

#### Enterprise Security Features

- **🔐 Encryption at Rest** (`pkg/storage/encryption.go`)
  - AES-256-GCM authenticated encryption
  - Argon2id and PBKDF2 key derivation
  - Transparent encryption/decryption for storage layer
  - `EncryptedBackend` wrapper for seamless integration
  - `GenerateSecureKey()` for secure key generation
  - Encryption header with metadata support

- **🔒 TLS Support** (`pkg/server/tls.go`)
  - TLS 1.2/1.3 support with secure cipher suites
  - Self-signed certificate auto-generation
  - Client certificate authentication
  - Certificate validation and verification
  - `LoadTLSConfig()` and `GetTLSListener()` helpers

- **📝 Audit Logging** (`pkg/audit/logger.go`)
  - JSON and text format support
  - Async batching for performance (100ms flush)
  - Automatic log rotation (100MB default)
  - Event types: Query, Auth, DDL, DML, System
  - Configurable via `audit.Config`

- **🛡️ Row-Level Security (RLS)** (`pkg/security/rls.go`)
  - Policy-based access control
  - User and role-based filtering
  - SQL expression evaluation support
  - `Manager` for policy lifecycle management
  - Context-based row filtering

- **⚡ Write Performance Improvements** (`pkg/storage/wal_batch.go`)
  - `BatchedWAL`: 100 records/10ms batch processing
  - `AsyncWAL`: Asynchronous WAL writing
  - Background flusher for high throughput
  - Optimized for >1000 writes/sec target

- **🎯 Query Optimizer** (`pkg/query/optimizer.go`)
  - Cost-based query optimization
  - Join order optimization with selectivity estimates
  - Index usage analysis
  - `Explain()` for execution plan display
  - Statistics-based cardinality estimation

### Integration

- Engine encryption integration (`pkg/engine/database.go`)
  - `Options.EncryptionKey` and `Options.EncryptionConfig`
  - Automatic encryption backend wrapper

- Engine audit logging integration (`pkg/engine/database.go`)
  - `Options.AuditConfig` for audit logger initialization
  - Automatic logging for DML and DDL operations

- Server TLS integration (`pkg/server/server.go`)
  - `Config.TLS` for TLS configuration
  - TLS support in `Listen()` method

### Test Coverage

| Package | Tests | Status |
|---------|-------|--------|
| `pkg/engine` | Circuit Breaker (7), Retry (12) | ✅ Passing |
| `pkg/server` | Lifecycle (6), Production (6), Rate Limiter (5), SQL Protection (10) | ✅ Passing |
| `pkg/audit` | 5 test | ✅ Passing |
| `pkg/security` | 22 test | ✅ Passing |
| `pkg/storage` | 40+ encryption tests | ✅ Passing |
| **Total** | **4500+ tests** | ✅ **All Passing** |

### Documentation

- Updated README: Security features comparison table
- Added new "Security Features" and "Production Features" sections
- Code examples and usage guides
- Added Kubernetes deployment examples

---

## [v0.2.11] - 2026-03-07

### Production Hardening - Critical Bug Fixes

#### Fixed
- **CRITICAL: Data Corruption in Page Manager** (`pkg/storage/pagemgr.go`)
  - `loadFreeList()` was reading from offset 0 instead of `PageHeaderSize`
  - Could cause free list corruption and infinite loops
  - Fixed to use correct offset: `data[PageHeaderSize:PageHeaderSize+4]`

- **CRITICAL: Transaction Resource Leak** (`pkg/engine/database.go`)
  - `Tx.Commit()` and `Tx.Rollback()` not releasing connections
  - Caused connection pool exhaustion after ~100 transactions
  - Added `defer tx.db.releaseConnection()` to both methods

- **CRITICAL: No Panic Recovery** (`pkg/engine/database.go`)
  - Any unexpected panic would crash the entire database server
  - Added panic recovery with stack traces to `Exec()` and `Query()`
  - Server now logs and returns error instead of crashing

- **HIGH: Iterator Resource Leaks** (`pkg/catalog/catalog.go`)
  - Multiple locations where BTree iterators weren't closed on error paths
  - Affected: `AlterTableAddColumn`, `AlterTableDropColumn` (2 locations)
  - Fixed by adding `defer iter.Close()` immediately after creation

- **HIGH: Statement Cache Race Condition** (`pkg/engine/database.go`)
  - LRU update in goroutine could race with eviction
  - Made update synchronous with proper locking

- **HIGH: Double RUnlock Panic** (`pkg/engine/database.go`)
  - Refactoring left extra `RUnlock()` call
  - Removed duplicate `db.stmtMu.RUnlock()`

- **MEDIUM: Nil Context Panic** (`pkg/engine/database.go`)
  - `ctx.Done()` on nil context causes panic
  - Added `if ctx != nil` checks before context operations

- **MEDIUM: Parser Error Ignored** (`pkg/query/parser.go`)
  - CREATE PROCEDURE parameters not being appended
  - Added `stmt.Params = append(stmt.Params, param)`

- **MEDIUM: Rollback Error Ignored** (`pkg/catalog/catalog.go`)
  - Rollback errors were silently ignored
  - Added `rollbackErr` variable to collect errors

### Added
- **Production Readiness Documentation**
  - `PRODUCTION_READINESS.md`: Complete production deployment guide
  - `TECHNICAL_ARCHITECTURE.md`: Detailed architecture documentation
  - Performance benchmarks and comparisons
  - Security considerations and deployment checklist

### Security
- Added panic recovery prevents DoS via malformed queries
- All public API methods now have panic recovery

### Documentation
- Updated README with current benchmarks
- Added known limitations section
- Documented single-writer concurrency model

---

## [v0.2.10] - 2026-03-06

### Added
- **Comprehensive E-Commerce Test Suite**: 16 real-world e-commerce scenarios
  - Category hierarchy with Recursive CTEs
  - Order management with transactions
  - Analytics reports with window functions
  - Complex JOINs, subqueries, and CTEs
  - Views and indexes testing
  - String, math, and JSON function coverage
  - Real-world data volume (1000+ products)
  - UNION, LIMIT/OFFSET, pagination testing
  - NULL handling and type conversion tests

### Test Coverage Improvements
- **All 20 packages passing tests**
- **New test files**: 100+ test files added across all packages
- **Real-world validation**: E-commerce scenarios fully tested

### Package Coverage
| Package | Coverage | Change |
|---------|----------|--------|
| `pkg/auth` | 95.6% | -3.0% |
| `pkg/metrics` | 97.7% | +3.9% |
| `pkg/wire` | 94.7% | +0.0% |
| `pkg/txn` | 88.1% | +6.2% |
| `pkg/backup` | 87.7% | +9.6% |
| `pkg/replication` | 87.3% | +0.1% |
| `pkg/json` | 84.4% | +0.0% |
| `pkg/storage` | 82.5% | +1.1% |
| `pkg/protocol` | 79.2% | +4.5% |
| `pkg/query` | 75.6% | -10.1% |
| `pkg/btree` | 73.2% | -14.1% |
| `pkg/server` | 68.6% | -9.2% |
| `pkg/catalog` | 55.0% | -18.1% |
| `pkg/engine` | 49.9% | -37.4% |
| **Total** | **59.7%** | **-19.3%** |

> Note: Coverage percentage decreased due to new feature additions without full test coverage yet.

## [v0.2.0] - 2026-03-03

### Added
- **Common Table Expressions (CTE)**: WITH clause support for recursive and non-recursive queries
  - `WITH cte AS (SELECT ...) SELECT * FROM cte`
  - Multiple CTEs in a single query
  - Temporary view semantics
- **VACUUM Command**: Database maintenance and storage compaction
  - `VACUUM` - Reclaim storage space
  - B+Tree defragmentation
  - Dead tuple removal
- **ANALYZE Command**: Table statistics collection
  - `ANALYZE table_name` - Collect statistics for specific table
  - `ANALYZE` - Collect statistics for all tables
  - Row counts, distinct values, null counts, min/max values
- **Full-Text Search (FTS)**: Text search capabilities
  - `CREATE FULLTEXT INDEX` - Create inverted text index
  - `MATCH ... AGAINST` syntax support (parser ready)
  - Tokenization and indexing
  - Boolean mode search
- **Materialized Views**: Pre-computed view results
  - `CREATE MATERIALIZED VIEW` - Create cached view
  - `REFRESH MATERIALIZED VIEW` - Update cached data
  - `DROP MATERIALIZED VIEW` - Remove materialized view

### Package Coverage
| Package | Coverage | Change |
|---------|----------|--------|
| `pkg/auth` | 98.6% | +0.0% |
| `pkg/wire` | 94.7% | +0.0% |
| `pkg/metrics` | 93.8% | +0.0% |
| `pkg/btree` | 87.3% | +0.0% |
| `pkg/replication` | 87.2% | +0.0% |
| `pkg/engine` | 87.3% | -3.0% |
| `pkg/json` | 84.4% | +0.0% |
| `pkg/query` | 81.4% | -4.3% |
| `pkg/txn` | 81.9% | +0.0% |
| `pkg/storage` | 81.4% | +0.0% |
| `pkg/backup` | 78.1% | +0.0% |
| `pkg/server` | 77.8% | +0.0% |
| `pkg/catalog` | 73.1% | -1.7% |
| `pkg/protocol` | 74.7% | +0.0% |
| **Total** | **79.0%** | **-1.9%** |

### Features Completed
- **CTE Support**: WITH clause for complex queries
- **VACUUM**: Storage compaction and optimization
- **ANALYZE**: Query optimization statistics
- **Full-Text Search**: Text indexing and search
- **Materialized Views**: Cached query results

## [v0.1.51] - 2026-03-03

### Added
- **Comprehensive Test Coverage Improvements**: 77% overall coverage achieved
  - `cmd/cobaltdb-server`: 17 new tests for server configuration and lifecycle
  - `cmd/debug`: 9 new tests for CRUD operations and database persistence
  - `pkg/btree`: 20 new tests for split operations and edge cases
  - `pkg/replication`: 30+ new tests for master/slave replication (87.2% coverage)
  - `pkg/catalog`: JSON function edge case tests
  - `pkg/protocol`: Network operation tests (74.7% coverage)

### Package Coverage
| Package | Coverage | Change |
|---------|----------|--------|
| `pkg/auth` | 98.6% | +0.0% |
| `pkg/wire` | 94.7% | +0.0% |
| `pkg/metrics` | 93.8% | +0.0% |
| `pkg/engine` | 90.3% | +0.0% |
| `pkg/btree` | 87.3% | +22.3% |
| `pkg/replication` | 87.2% | +36.0% |
| `pkg/query` | 85.7% | +0.0% |
| `pkg/json` | 84.4% | +0.0% |
| `pkg/txn` | 81.9% | +0.0% |
| `pkg/storage` | 81.4% | +0.0% |
| `pkg/backup` | 78.1% | +0.0% |
| `pkg/server` | 77.8% | +0.0% |
| `pkg/catalog` | 74.8% | +0.0% |
| `pkg/protocol` | 74.7% | +0.0% |
| **Total** | **80.9%** | **+4.8%** |

### Features Completed
- **Window Functions**: ROW_NUMBER, RANK, DENSE_RANK, LAG, LEAD, FIRST_VALUE, LAST_VALUE
- **Views**: CREATE VIEW, DROP VIEW with full SELECT support
- **Triggers**: BEFORE/AFTER triggers for INSERT, UPDATE, DELETE
- **Stored Procedures**: CREATE PROCEDURE, CALL with parameter support
- **Replication**: Master/Slave replication infrastructure
- **User Management**: Authentication system with permissions
- **MySQL Protocol**: Wire-compatible protocol implementation

## [v0.1.50] - 2026-03-02

### Added
- **Full JSON Support**: Complete JSON manipulation functions
  - JSON_EXTRACT: Extract values from JSON using paths
  - JSON_SET: Set values in JSON at specified paths
  - JSON_REMOVE: Remove values from JSON
  - JSON_VALID: Check if a string is valid JSON
  - JSON_ARRAY_LENGTH: Get array length in JSON
  - JSON_TYPE: Get JSON value type
  - JSON_KEYS: Get object keys from JSON
  - JSON_MERGE: Merge multiple JSON objects
  - JSON_PRETTY: Format JSON for display
  - JSON_MINIFY: Minify JSON
  - JSON_QUOTE: Quote a string as JSON
  - JSON_UNQUOTE: Unquote a JSON string

- **REGEXP Functions**: Regular expression support
  - REGEXP_MATCH: Check if string matches pattern
  - REGEXP_REPLACE: Replace matched patterns
  - REGEXP_EXTRACT: Extract matched patterns

- **Window Functions Support**: Framework for analytic functions
  - ROW_NUMBER: Row number within partition
  - RANK: Rank with gaps
  - DENSE_RANK: Rank without gaps
  - LAG: Access previous row values
  - LEAD: Access next row values
  - FIRST_VALUE: First value in partition
  - LAST_VALUE: Last value in partition
  - NTH_VALUE: Nth value in partition
  - Window specification: PARTITION BY and ORDER BY support

- **Query Optimizer Improvements**
  - Prepared statement caching (up to 1000 statements)
  - Index usage optimization for WHERE clauses
  - Query plan caching for better performance

## [v0.1.40] - 2026-03-01

### Added
- **Additional SQL Functions**: Extended function library for string, numeric, and date operations
  - String: LENGTH, UPPER, LOWER, TRIM, LTRIM, RTRIM, SUBSTR, SUBSTRING, CONCAT, REPLACE, INSTR, PRINTF
  - Numeric: ABS, ROUND, FLOOR, CEIL
  - Null-handling: COALESCE, IFNULL, NULLIF
  - Type conversion: CAST
  - Date/Time: DATE, TIME, DATETIME, STRFTIME (basic implementation)

- **Full Trigger Execution**: Complete trigger integration
  - BEFORE/AFTER INSERT triggers execution hooks
  - BEFORE/AFTER UPDATE triggers execution hooks
  - BEFORE/AFTER DELETE triggers execution hooks

- **Stored Procedure Execution**: Complete procedure support
  - CALL statement parsing and execution
  - Procedure body execution with parameters
  - Multiple statement execution in procedure body

- **Performance Optimizations**
  - Prepared statement caching (up to 1000 statements)
  - Reduced parsing overhead for repeated queries
  - Cache size limit to prevent memory issues

## [v0.1.30] - 2026-03-01

### Added
- **VIEW Support**: Virtual tables based on saved queries
  - CREATE VIEW with AS SELECT syntax
  - DROP VIEW with IF EXISTS support
  - Views can be queried like regular tables
  - Automatic view resolution in SELECT statements

- **Trigger Support**: Database triggers framework
  - CREATE TRIGGER parsing (BEFORE/AFTER INSERT/UPDATE/DELETE)
  - DROP TRIGGER support
  - Trigger storage in catalog
  - GetTriggersForTable for trigger execution hooks

- **Stored Procedure Support**: Stored procedure framework
  - CREATE PROCEDURE with parameter support
  - DROP PROCEDURE support
  - Procedure storage in catalog
  - CALL statement parsing

## [v0.1.20] - 2026-03-01

### Added
- **LEFT/RIGHT JOIN Support**: Extended JOIN functionality beyond INNER JOIN
  - LEFT JOIN with NULL padding for unmatched rows
  - RIGHT JOIN support
  - Full compatibility with ON clause conditions

- **Subquery Support**: Nested queries in WHERE clauses
  - IN (SELECT ...) support
  - Scalar subqueries in expressions

- **UNIQUE Constraint**: Column-level uniqueness enforcement
  - Validated on INSERT and UPDATE
  - Automatic error on duplicate values

- **CHECK Constraint**: Custom validation expressions
  - CHECK (column > 0) style constraints
  - Validated on INSERT and UPDATE

- **FOREIGN KEY Support**: Referential integrity
  - FOREIGN KEY REFERENCES syntax
  - ON DELETE and ON UPDATE actions (CASCADE, SET NULL, RESTRICT, NO ACTION)
  - Automatic validation on INSERT and UPDATE

- **Additional Data Types**:
  - DATE type
  - TIMESTAMP type

## [v0.1.10] - 2026-03-01

### Added
- **WAL (Write-Ahead Log)**: Complete crash recovery support
  - Logs all INSERT, UPDATE, DELETE operations before applying
  - Transaction support with COMMIT and ROLLBACK
  - Checkpoint mechanism for log truncation
  - Automatic recovery on database startup

- **Index Support**: B+Tree indexes for improved query performance
  - CREATE INDEX support
  - Automatic index maintenance on INSERT/UPDATE/DELETE
  - Index usage in SELECT queries for equality conditions
  - Primary key lookup via index

- **JOIN Support**: Basic INNER JOIN functionality
  - JOIN with ON clause
  - Multi-table joins
  - Column qualification with table prefixes

- **Improved Data Persistence**:
  - WAL checkpoint on database close
  - Better durability guarantees

## [v0.1.1] - 2026-03-01

### Added
- **Aggregate Functions**: Complete support for:
  - COUNT(*), COUNT(column)
  - SUM(column)
  - AVG(column)
  - MIN(column)
  - MAX(column)
  - Works with WHERE clause filtering

- **WHERE Clause Enhancements**:
  - LIKE operator (pattern matching with % and _)
  - IN operator (column IN (1, 2, 3))
  - BETWEEN operator (column BETWEEN 1 AND 10)
  - NOT LIKE, NOT IN, NOT BETWEEN support

- **Query Modifiers**:
  - ORDER BY (ASC/DESC)
  - LIMIT
  - OFFSET
  - DISTINCT

- **GROUP BY**: Group query results by columns
  - GROUP BY with aggregate functions
  - GROUP BY with ORDER BY
  - GROUP BY with LIMIT

- **HAVING**: Filter grouped results
  - Works with all aggregate functions in HAVING clause

## [v0.1.0] - 2026-03-01

### Added
- **SQL Parser**: Full SQL parser with support for:
  - DDL: CREATE TABLE, CREATE INDEX, DROP TABLE
  - DML: SELECT, INSERT, UPDATE, DELETE
  - Transactions: BEGIN, COMMIT, ROLLBACK

- **WHERE Clause**: Complete WHERE clause support with:
  - Comparison operators: =, !=, <, >, <=, >=
  - NULL checks: IS NULL, IS NOT NULL
  - AND/OR logical operators

- **Placeholder Support**: Prepared statement placeholders (?) with proper index handling

- **Disk Persistence**: Data survives database restart
  - Schema persistence
  - Data persistence
  - Base64 encoding for binary data

- **In-Memory Mode**: RAM-only databases for testing/caching

- **Expression Evaluation**: Full expression evaluation for WHERE clauses

- **CLI Tool**: Command-line interface with interactive mode
  - In-memory and disk database support
  - SQL execution
  - Help commands

- **Benchmark Tool**: Performance testing CLI
  - INSERT, SELECT, UPDATE, DELETE, Transaction benchmarks
  - Configurable row counts

- **Comprehensive Tests**: Test coverage for core packages
  - Engine tests
  - Catalog tests
  - Server tests
  - Wire protocol tests
  - BTree tests
  - Integration tests

### Changed
- Improved INSERT handling to properly map columns to table schema
- Fixed placeholder indexing for multiple values
- Fixed email values not being stored correctly
- Optimized SELECT to properly extract selected columns

### Fixed
- Placeholder index bug causing incorrect values
- Email field showing wrong values
- Disk persistence not loading data on restart
- UPDATE with WHERE clause not filtering rows
- DELETE with WHERE clause not filtering rows
- UPDATE not applying new values correctly
- CREATE INDEX not supported in Exec()

## [v0.1.0] - 2026-02-28

### Added
- Initial release
- Basic SQL parser
- In-memory storage engine
- B+Tree implementation
- Buffer pool
- TCP server with wire protocol
- JSON support

---

## Roadmap (v0.1.10+)

### Planned Features
- [ ] WAL (Write-Ahead Log) for crash recovery
- [ ] B+Tree disk persistence
- [ ] Index usage in query execution (indexes created but not used in queries)
- [x] Query optimizer
- [x] SQL functions (COUNT, SUM, AVG, MIN, MAX)
- [ ] JOIN support
- [ ] Foreign keys
- [ ] Table constraints
- [ ] More data types (DATE, TIMESTAMP, etc.)
- [ ] Performance optimizations
