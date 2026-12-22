# MySQL differential baseline

The baseline (P01, tasks #7 and #8 of
`docs/agents/mysql-8.x-compatibility-roadmap.md`) runs the cases in
`mysql84_baseline.json` against a fresh MySQL server of a pinned reference
release and a freshly built `cobaltdb-server`, then compares what each one does.

| Reference | Command | Image (Official Image index) | Server reports |
| --- | --- | --- | --- |
| 8.4 (default) | `make mysql-diff-84` | `docker.io/library/mysql@sha256:dda33f32f0a2dce4cdbf3ffc3ea4db2a99d8f3fa4f22ad41986995f5b9fa46e5` | `VERSION()` 8.4.13, `VERSION_WITH_UPDATE()` 8.4.13.1 |
| 8.0 | `make mysql-diff-80` | `docker.io/library/mysql@sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b` | `VERSION()` 8.0.46 (the final 8.0 release; no `VERSION_WITH_UPDATE()`) |

The runner starts containers with `--pull=never`, so pull each image once first:

```bash
docker pull docker.io/library/mysql@sha256:dda33f32f0a2dce4cdbf3ffc3ea4db2a99d8f3fa4f22ad41986995f5b9fa46e5
docker pull docker.io/library/mysql@sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b
make mysql-diff-84
make mysql-diff-80
# keep the full JSON report (observations of both servers, metadata):
MYSQLDIFF_REPORT=$PWD/mysqldiff-report.json make mysql-diff-80
```

Each run reports its reference and the exact server version in its log
(`REFERENCE MySQL 8.0: server reports 8.0.46`), its `SUMMARY` line and the
report's `reference` and `mysql_exact_version` fields, so the two references
stay separate.

The target runs `go test -tags mysqldiff -run '^TestMySQLDifferential$' -v ./test/`
in a `systemd-run` scope (MemoryMax=6G, no swap) when one is available. Without the
`mysqldiff` build tag the live test is not compiled. The default suite
(`go test ./test/`) runs only the comparator's and reference rules' unit tests
(`test/mysqldiff_test.go`, `test/mysqldiff_reference_test.go`), which need no
Docker.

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
   lacks is recorded as an error, with its code. The server's identity must
   match the reference (`DiffReference.CheckIdentity`). `VERSION()` must be of
   the reference's series. On 8.4.13 and later, `VERSION_WITH_UPDATE()` must
   return an update of that version, which is reported as the exact version.
   On releases without the function (8.0, 8.4.0-8.4.12) it must fail with 1305,
   and `VERSION()` is the exact version. The metadata is read with
   `parity_probe` selected, because without a default database 8.0 answers the
   unknown function with 1046.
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

These hold MySQL 8.4's answer. A step whose answer differs on another reference
adds `mysql_versions`, for example `{"8.0": {"affected": 0, "warnings": [...]}}`.
That expectation replaces the MySQL side on that reference only. If it equals
CobaltDB's expectation, the step becomes a shared expectation there; otherwise
it is a pinned difference (`ResolveDiffStep`). Every step must be valid on every
reference. Overrides name only known non-default references.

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
| `MYSQLDIFF_REFERENCE` | `8.4`; `8.0` selects MySQL 8.0.46 (`make mysql-diff-80` sets it) |
| `MYSQLDIFF_IMAGE` | the reference's image (table above). It must be present locally. For offline runs, give a local image ID of the same series, e.g. `sha256:a0225d1ea6631c8bc2385dc4c2faba17bbf1834ecf369e1659a9a382bd8d5dd7` (the 8.4.13.0 image of the roadmap's original observations). An image of another series fails the identity check. |
| `MYSQLDIFF_FIXTURE` | `testdata/mysqldiff/mysql84_baseline.json` (relative to `test/`) |
| `MYSQLDIFF_REPORT` | unset; a path to write the JSON report to |
| `MYSQLDIFF_KEEP` | unset; set it to keep the MySQL container and its data volume for inspection (remove them with `docker rm -f --volumes <name>`) |

## MySQL version matrix (8.0.46 to 8.4)

Live results come from `make mysql-diff-80` and `make mysql-diff-84` against the
pins above, run on 2026-12-06 against cobaltdb-server built from this tree
(the rows closed since were rerun on 2026-12-22).
They are pinned in the fixture cases named here, so a rerun shows any change.
The 8.1.0-8.3.0 rows are source-reviewed only: no live reference runs for them.
They name the release whose notes introduced the change; the 8.0.46 and 8.4
pins show only where it ended up.

Kinds:

- **MySQL-version difference**: 8.0.46 and 8.4 answer differently.
- **CobaltDB difference**: CobaltDB answers differently from the reference named.
- **Documentation-only**: no CobaltDB-visible effect was tested, or the feature
  is outside the Classic SQL surface.

Evidence:

- **live**: pinned in the fixture and checked on every run.
- **live probe**: observed once on both pins but not pinned, because its rows
  vary.
- **source**: official release notes or manual only.

### Pinned on both references

| Change (introduced) | MySQL 8.0.46 | MySQL 8.4.13 | CobaltDB | Kind | Evidence | Case | Owner |
| --- | --- | --- | --- | --- | --- | --- | --- |
| The roadmap differences still open | same as 8.4 | as in the roadmap | as in the roadmap | CobaltDB difference (both) | live | the roadmap cases but P01-AGG-1140, P01-UNIQUE-PREFIX, P01-DEEP-CORRELATION, P01-PERFORMANCE-SCHEMA and P01-SUBQUERY-OUTER-TYPES | #12-#14, #15-18, #28 (ST_Union matches; only ST_AsText's wire type, LONGTEXT in MySQL and TEXT here, differs) |
| ONLY_FULL_GROUP_BY (closed by #9) | 1140 for a column beside an aggregate without GROUP BY (also WHERE 1=0, LIMIT 0); 1055 for a column no GROUP BY column, PRIMARY KEY or UNIQUE NOT NULL key determines (nullable UNIQUE and an outer join's null side prove nothing); ANY_VALUE and an AND of single values accepted; relaxed once sql_mode drops the mode | same | same | none (shared expectation) | live | P01-AGG-1140 | #9 |
| Stored program sql_mode for ONLY_FULL_GROUP_BY (closed by #9) | procedures, functions (SELECT and INSERT VALUES) and triggers group under the sql_mode they were created with: a body created under '' runs the loose grouping from a strict caller, one created under DEFAULT is 1055 from a relaxed caller; @@sql_mode inside a procedure is its creation mode, a nested CALL and an error give the caller's back, CALL arguments group under the caller's mode; ROUTINES/TRIGGERS.SQL_MODE report each creation mode | same | same (after the first #9 change: every body grouped under the caller's mode) | none (shared expectation) | live | P02-ROUTINE-SQL-MODE | #9 |
| UNIQUE key on a column prefix (closed by #10) | 1062 for a shared prefix; REPLACE 2, ODKU 2 affected rows | same | same | none (shared expectation) | live | P01-UNIQUE-PREFIX | #10 |
| INSERT IGNORE duplicate warning (closed by #34) | 0 rows affected; Warning 1062 `Duplicate entry 'v' for key 't.u'` for a UNIQUE column, `'1' for key 't.PRIMARY'`, `'1-2' for key 't.ab'` for a composite key; cleared by the next clean statement; a plain duplicate INSERT is error 1062 | same | same (the engine words the warning so also without pkg/protocol) | none (shared expectation) | live | P02-INSERT-IGNORE-DUP-WARNING | #34 |
| Unqualified outer references in nested subqueries (closed by #11) | nearest scope: 1, 2 two and three levels up; IN/EXISTS through a FROM-bearing scope; 1052 for a name two outer tables share, also with no row read (WHERE 1=0) unless a nearer scope has it, 1054 for none | same | same | none (shared expectation) | live | P01-DEEP-CORRELATION | #11 |
| Merged USING/NATURAL column in correlated subqueries (closed by #37) | one result column per joined name: a scalar, IN or EXISTS subquery one or two levels down reads the merged value (the preserved side for unmatched LEFT/RIGHT rows, chained merges too); qualified references keep each table's value; a nearer table's column wins; 1052 when a table outside the merge (ON join, comma) has the name, also with no row read | same | same (before #37: 1052 for every nested merged reference) | none (shared expectation) | live | P02-USING-MERGED-CORRELATION | #37 |
| Forward SELECT alias reference in a subquery (closed by #38) | 1247 / 42S22 `Reference 'w' not supported (forward reference in item list)` when a subquery of item k (any depth, IN/EXISTS too, a nested query's own alias, a derived table's items) reads an alias of item k or later that no nearer scope or source column has, also with no row read and at prepare; a source or nearer column binds instead; unknown names 1054, two sources 1052; with both, the reference bound first decides (an earlier item's 1052 before a later item's 1247 and the reverse; the SELECT list before WHERE) | same | same (before #38: 1054 at execution, no error without rows or at prepare) | none (shared expectation) | live | P02-FORWARD-ALIAS-1247 | #38 |
| Merged USING/NATURAL name against a third source (closed by #42) | 1052 / 23000 `Column 'id' in <clause> is ambiguous` when a source outside the merge (ON join, comma, either side) has the merged name: field list, WHERE, ON (sources joined so far), GROUP BY, HAVING inside aggregates, ORDER BY and window specifications (`window partition by` / `window order by`, bound after every other clause, so an earlier clause's 1052 or 1054 wins; a bare window name naming a select item that reads one column of the name is that item, one naming only another item is 1054 `Unknown column 'id' in 'window partition by'`; closed by #51), also with no row read and at prepare; a query nested in a scalar, EXISTS or IN subquery binds its window specifications where it stands, so their 1052 (or its own clauses' earlier 1052/1054) is raised at prepare and with empty inputs, in bind order with the enclosing clauses (closed by #58); a SELECT alias or select item of the name hides it for a bare GROUP BY/ORDER BY item and in HAVING, never in WHERE, the field list or expressions; the reference bound first decides against a 1247 | same | same (before #42: the merged column was read and rows returned; before #58 a nested query's window read NULL, and a correlated one next to the enclosing query's own window was computed over the outer rows) | none (shared expectation) | live | P02-USING-THIRD-SOURCE-1052 | #42, #51, #58 |
| USING/NATURAL operand with a joined name twice (closed by #46) | 1052 / 23000 `Column 'id' in from clause is ambiguous` when an operand of a USING or NATURAL join has a joined name twice (an ON, CROSS or STRAIGHT join's tables side by side; an earlier USING/NATURAL merge counts once), also with no row read and at prepare, for every name of a USING list before a missing one, through parenthesized and derived operands, before the statement's other clauses' errors, for a nested query where it stands, in UNION branches, a read CTE, INSERT ... SELECT, multi-table UPDATE/DELETE and CREATE VIEW; chained merges, comma boundaries, sources without the name and qualified ON joins keep working; a name the right operand lacks stays 1054; an unknown column MySQL binds first (earlier select item, nested query standing before, WHERE before GROUP BY/ORDER BY) stays its 1054, while a qualified name reaching past a nearer source of its qualifier that lacks the column to an outer one that has it (#47) leaves the 1052, and an aliased table's base name (`ou_a.x` over `FROM ou_a p`) is such an unknown column (#54) | same | same (before #46: the join used one of the columns and returned rows) | none (shared expectation) | live | P02-USING-OPERAND-1052 | #46, #54 |
| Merged USING/NATURAL name across a shadowing alias (closed by #44) | a correlated subquery's unqualified merged name reads the outer merged column (preserved side for unmatched LEFT/RIGHT rows) when a source between them reuses a merged table's alias without a column of the name, EXISTS/IN too, also with no row read; a nearer column wins, two nearer ones or a third outer source stay 1052, qualified references keep their own scope | same | same (before #44: 1052 at execution, for RIGHT joins also at prepare) | none (shared expectation) | live | P02-USING-MERGED-ALIAS-CAPTURE | #44 |
| Qualified outer reference past a same-named source without the column (closed by #47) | a correlated subquery's `t.c` reads the outer `t.c` when every source named `t` between them lacks `c` (derived table, base table, aliased outer table; ON, EXISTS/IN, comma and outer joins, several levels), also with no row read; a nearer `t` that has `c` wins, another inner source with a `c` does not catch it, a `c` no source `t` has stays 1054, and a single outer source is read only by the name it is visible by (`qz.x` or `t.x` over `FROM t p` is 1054) | same | same (before #47: 1054 at execution; another inner source's `c` was read) | none (shared expectation) | live | P02-QUALIFIED-OUTER-FALLBACK | #47 |
| Outer column in a subquery's GROUP BY / ORDER BY (closed by #48) | the outer value is a constant of the outer row, not a column position (only an integer literal is one): one group and an unchanged order for every value (NULL, 0, negative, DECIMAL, DOUBLE, string, past the select list, or naming a valid position), through nested, EXISTS/IN and LATERAL subqueries and a qualifier reaching past a local source without the column (#47), and for a prepared statement executed with each value; written positions keep their columns and 1054 past the select list | same | same (before #48: 1054 `Unknown column 'n' in 'order clause'`/`'group statement'`, 1242 or 1105, or a silent sort by the select list's column n) | none (shared expectation) | live | P02-OUTER-REF-NOT-ORDINAL | #48 |
| Decimal, exponent or negative number in GROUP BY / ORDER BY (closed by #52) | only an unsigned integer literal is a column position (01, +1, (1) too): 1.0, 1.5, 1e0, 10e-1, .1e1, 1., -1, -1.0 are constants even with an integral value, so the next key orders the rows (insertion order alone) and GROUP BY makes one group (1055 for an ungrouped column), with no 1054 past the select list, in single-table, DISTINCT, LIMIT, grouped, joined, derived, CTE, nested and set operation queries and prepared statements; written positions keep their columns and 1054s; WITH ROLLUP over such a constant gives NULL and GROUPING() 1 on its subtotal rows (#408), and an integer literal past 18446744073709551615 is a DECIMAL constant while one up to it is a position named as written in 1054; that position is the value's low 32 bits (4294967297 is column 1, #56), 1054 named as written when they are zero or past the select list (4294967296, 4294967299, 18446744073709551615) | same | same (before #56: 1054 for every position past 2147483647; before #52: the number's integral value was read as a position: the rows sorted by that column, 1054 past the select list, 1105 for GROUP BY of an aggregate's position) | none (shared expectation) | live | P02-NUMERIC-LITERAL-NOT-ORDINAL | #52, #56 |
| Column type of a scalar subquery reading an outer column (closed by #36) | INT (the outer column's type) | INT | INT (before #36: BIGINT, same rows) | none (shared expectation) | live | P01-SUBQUERY-OUTER-TYPES | #36 |
| `@@default_authentication_plugin` removed (8.4.0) | `caching_sha2_password`, warning 1287 | 1193 | `mysql_native_password` | both | live | P01-V84-AUTH-DEFAULTS | #20 |
| `mysql_native_password` disabled by default (8.4.0; deprecated 8.1.0, optional 8.2.0) | PLUGINS: ACTIVE | PLUGINS: DISABLED | ACTIVE | both | live | P01-V84-AUTH-DEFAULTS | #20 |
| `@@authentication_policy` | `*,,` | `*,,` | NULL | CobaltDB difference (both) | live | P01-V84-AUTH-DEFAULTS | #20 |
| `expire_logs_days` removed (8.2.0) | `0`, warning 1287 | 1193 | NULL | both | live | P01-V84-REMOVED-VARIABLES | #32 |
| `have_ssl` removed (8.4.0) | `YES`, warning 1287 | 1193 | `DISABLED` | both | live | P01-V84-REMOVED-VARIABLES | #32 |
| `binlog_transaction_dependency_tracking` removed (8.4.0; deprecated 8.2.0) | `COMMIT_ORDER`, warning 1287 | 1193 | NULL | both | live | P01-V84-REMOVED-VARIABLES | #32 |
| `restrict_fk_on_non_standard_key` added (8.4.0) | 1193 | `1` | NULL | both | live | P01-V84-REMOVED-VARIABLES | #32 |
| QUALIFY, TABLESAMPLE reserved (8.4.0) | accepted as column names | 1064 | accepted | both | live | P01-V84-RESERVED-WORDS | #32 |
| MASTER_BIND no longer a keyword (8.4.0) | 1064 | accepted | accepted | MySQL-version difference | live | P01-V84-RESERVED-WORDS | - |
| MANUAL nonreserved (reserved in 8.4.0, nonreserved since 8.4.11) | accepted | accepted | accepted | none on these pins | live | P01-V84-RESERVED-WORDS | - |
| `LOCK TABLES ... LOW_PRIORITY WRITE` a syntax error (8.4.0) | accepted, warning 1287 | 1064 | 1064 | MySQL-version difference | live | P01-V84-SYNTAX-REMOVALS | #32 |
| `$` starting an unquoted identifier (8.1.0 notes: several `$` a syntax error) | `$a$` accepted, warning 1681 | `$a$` 1064 | accepted | both | live | P01-V84-SYNTAX-REMOVALS | #32 |
| Version comment right after the version number deprecated (8.1.0) | warning 4164, column `1 +1` | warning 4164, column `1 +1` | same (before: no warning, column `1 /*!80000+1`); a comment for a later version than the server's is skipped, five version digits | none (shared expectation) | live | P01-V84-SYNTAX-REMOVALS | #32 |
| Foreign key to a non-unique key refused (8.4.0) | accepted | 6125 | accepted | both | live | P01-V84-DDL-RESTRICTIONS | #32 |
| FLOAT/DOUBLE AUTO_INCREMENT refused (8.4.0) | accepted, warning 3856 | 1063 | 1063 | MySQL-version difference | live | P01-V84-DDL-RESTRICTIONS | #32 |
| STR_TO_DATE range checks (8.2.0 notes) | NULL, warning 1411 | NULL, warning 1411 | NULL, warning 1411 | none on these pins (8.0.46 has it too) | live | P01-V8X-SAME-ON-BOTH | - |
| CURRENT_USER() as a VARCHAR default (8.1.0) | accepted | accepted | accepted | none on these pins (8.0.46 accepts it too) | live | P01-V8X-SAME-ON-BOTH | - |
| Outer ORDER BY of a window query over a derived table, view or CTE (closed by #60) | the outer query sorts by its ORDER BY before LIMIT/OFFSET, the windows computed over every row the WHERE keeps: a bare name is a select item (an alias first), a qualified name the source's column, a position the select item, a window function or its alias a key; views evaluated as derived tables and materialized CTEs alike, rows and column types pinned | same | same (before #60: rows in source order and LIMIT keeping the wrong ones, since the sort read the projected row by source column positions) | none (shared expectation) | live | P02-DERIVED-WINDOW-ORDER | #60 |
| Window references and select aliases (closed by #62) | a window function's arguments and qualified PARTITION BY / ORDER BY names read the source's columns, never a select alias of the same name, over base tables, joins (ON, USING, NATURAL), derived tables, views and CTEs; a bare PARTITION BY / window ORDER BY name is the source column over base tables and their joins, the select alias over a derived table, view or CTE; NULL source cells under non-NULL aliases, rows and column types pinned | same | same (before #62: the alias captured the window's references, qualified ones too, so SUM(v) summed w) | none (shared expectation) | live | P02-WINDOW-ALIAS-SOURCE | #62 |
| ORDER BY expression names and select aliases (closed by #63) | a name inside an ORDER BY expression reads the source's column before a select alias of the same name, over base tables, joins (ON, USING), derived tables, views and CTEs, with windows, WHERE and LIMIT/OFFSET; a bare ORDER BY alias, positions, qualified source names and aliases no source has keep reading the select item; NULL source cells under non-NULL aliases, rows and column types pinned; in a join, such a name two sources have (ON, USING without merging it, comma and derived joins, empty inputs, WHERE 1 = 0, LIMIT 0, a USING merge plus a third source) is 1052 before any row, after earlier field-list and WHERE errors, while a USING/NATURAL merge of the name counts once | same | same (before #63: aliases were substituted inside every ORDER BY expression, so ORDER BY -v sorted by w; before #63's audit fix the join read one source's column silently instead of 1052) | none (shared expectation) | live | P02-ORDER-BY-EXPR-SOURCE | #63 |
| Grouped windows and select aliases (closed by #64) | window functions over grouped rows read the group's source columns, not a select alias of the same name: arguments and PARTITION BY / ORDER BY keys, bare and qualified, over base tables, joins (ON, USING) and a derived table joined to a table, with WHERE/HAVING/LIMIT; over an inlined view or CTE a bare key reads the alias (#62); NULL source cells under non-NULL aliases, rows and column types pinned | same | same (before #64: the alias stood in for the grouped column, so SUM(v) summed w) | none (shared expectation) | live | P02-GROUPED-WINDOW-ALIAS-SOURCE | #64 |
| Grouped windows over a derived table or view (closed by #67) | window functions of a grouped or aggregating query over one derived table or a view evaluated as one are computed over the groups HAVING keeps, before ORDER BY, DISTINCT and LIMIT/OFFSET; aggregates inside windows read the group's value, qualified group values and window aliases in ORDER BY work, a real NULL group value stays NULL, empty inputs keep MySQL's rows; `*` and `alias.*` items expand to the source's columns in their place (explicit items before and after a star, its repeated names, populated and empty inputs, a computed view; an unknown star table is 1051, audit #534); grouped queries without windows, an inlined view and #64's paths are controls; rows and column types pinned, star steps also column names | same | same (before #67: every window item of such a query was NULL; before #534: a grouped star over a derived source was one NULL column) | none (shared expectation) | live | P02-GROUPED-WINDOW-DERIVED | #67 |
| ORDER BY positions and qualified names under swapped aliases (closed by #65) | a standalone ORDER BY position orders by the select item at that position and a qualified name by the source column it binds, whatever the select aliases are called (SELECT v AS w, w AS v ... ORDER BY 1 / ORDER BY id, t.w), on single-table and window queries with WHERE, DESC, secondary keys, LIMIT/OFFSET and NULLs; bare names stay the aliases, expressions read the sources (#63), invalid positions are 1054; a select alias spelled like the generated sort key label (`__orderby_N`) never supplies a qualified or expression key, at index 0 or later, with windows and on empty input (audit #546); rows and column types pinned, label steps also column names | same | same (before #65: the position became the item's column name and a qualified name matched an alias of that name, so both sorted by the other column; before #546: an alias `__orderby_N` was taken for the generated key of ORDER BY item N) | none (shared expectation) | live | P02-ORDER-BY-STANDALONE-BINDING | #65 |
| ORDER BY positions and qualified names over evaluated derived tables and views (closed by #72) | the #65 binding over a derived table, a computed view and a CTE evaluated as one: a position orders by its select item and a qualified key (d.w) by the source column, also unprojected, under a computed alias or a visible `__orderby_N` label; bare names stay the aliases, expressions read the sources (#63), the window route (#60) is unchanged; DESC, NULLs, WHERE, DISTINCT, stars, a derived UNION ALL and LIMIT/OFFSET; column names, types and rows pinned | same | same (before #72: the derived projection matched the position's item and the qualified key by output name only, so both sorted by the column an alias spelled) | none (shared expectation) | live | P02-DERIVED-ORDER-KEY-BINDING | #72 |
| Qualified ORDER BY keys of joins under same-named select aliases (closed by #80) | a standalone qualified key (a.w) of a join sorts by the source column even when a select alias read from the same table (a.v AS w) spells its name; both-side qualifiers, an unprojected key, a NULL source under a non-NULL alias (LEFT JOIN), ASC/DESC, secondary keys with LIMIT/OFFSET, comma/RIGHT/USING joins, DISTINCT, a window over the key and visible `__orderby_N` labels; bare aliases, positions and expressions unchanged; column names, types and rows pinned | same | same (before #80: the join path counted the same-named alias as the qualified key's column and sorted by the alias) | none (shared expectation) | live | P02-JOIN-ORDER-KEY-BINDING | #80 |
| Grouped ORDER BY positions under swapped select aliases (closed by #81) | a written position of a grouped query sorts by its select item even when another item's alias spells the item's column (SELECT v AS w, w AS v ... GROUP BY ... ORDER BY 1 sorts by v); aggregates at positions, empty inputs, HAVING, DISTINCT, a window, a grouped join and derived table, GROUP BY positions, LIMIT/OFFSET and a position read backward through an index (rows within groups in descending key order); bare aliases unchanged, positions 3 and 0 are 1054; column names, types and rows pinned | same | same (before #81: the grouped order, the grouped derived order and the backward-read check found the position's column by name, so an alias of another item took its place) | none (shared expectation) | live | P02-GROUPED-ORDER-POSITION | #81 |
| ROLLUP group keys across qualification (closed by #82) | a WITH ROLLUP key is the same column whether the GROUP BY item or the select expression qualifies it (SELECT id AS w ... GROUP BY t.id WITH ROLLUP is NULL on the grand total; GROUPING(id), GROUPING(t.id) and GROUPING(alias.id) agree); several keys, swapped select aliases, expressions over the key, a joined table's column, HAVING on the key and on GROUPING, ordered results, aggregates reading the source value and a real NULL group; literal key (#52), positions and same-qualification controls; GROUPING of an ungrouped expression is 1055; column names, types and rows pinned | same | same (before #82: rolled-up keys were matched by text, so id and t.id were different keys and subtotals showed the last group's value; a HAVING rejecting every detail group returned no rows) | none (shared expectation) | live | P02-ROLLUP-KEY-IDENTITY | #82 |
| Grouped derived ORDER BY positions over stars (closed by #86) | a written position of a grouped query over a derived table names the result column at that position after star expansion (SELECT x.*, x.v AS k ... GROUP BY ... ORDER BY 3 sorts by k; SELECT x.*, x.v ... ORDER BY 2 by the star's w); unqualified and qualified stars, items before and after them, number and string items, repeated labels, aliases spelling a star column, NULLs, aggregates, DISTINCT, HAVING, LIMIT/OFFSET, a window and empty inputs; positions 0 and past the expanded width are 1054; column names, types and rows pinned | same | same (before #86: positions were resolved over the unexpanded select list, so one at or past a star sorted as a constant and one past a star named the wrong item) | none (shared expectation) | live | P02-GROUPED-DERIVED-STAR-POSITION | #86 |
| Grouped qualified ORDER BY keys under swapped aliases (closed by #85) | a qualified ORDER BY key of a grouped base-table query names the table's column, not a select alias spelling it (SELECT v AS w, w AS v ... GROUP BY t.v, t.w ORDER BY t.w sorts by the groups' w); omitted keys, expressions and aggregates aliased like the key, a table alias, ASC/DESC with NULLs, a secondary key, LIMIT/OFFSET, HAVING, DISTINCT, a window and empty inputs; bare alias, position, qualified item and join controls; column names, types and rows pinned | same | same (before #85: the key was matched to the result column named like it, the alias of another column) | none (shared expectation) | live | P02-GROUPED-QUALIFIED-ORDER-SOURCE | #85 |
| Grouped derived labels after a star (closed by #88) | an unaliased item of a grouped query over a derived table with a star is named after its text (SELECT x.*, 1 ... GROUP BY ... names its third column 1); literals, expressions and aggregates around a star, string and DECIMAL literals, repeated labels, aliases, ORDER BY positions, LIMIT/OFFSET and empty inputs; column names, types and rows pinned | same | same (before #88: colN, or FUNC() for aggregates, because the star widened the select list past the recorded item texts) | none (shared expectation) | live | P02-GROUPED-DERIVED-STAR-LABEL | #88 |
| Bare NULL select items' column type (closed by #89) | a bare NULL select item, aliased or not, is MySQL's NULL column type with and without rows (base, grouped, derived outer queries with and without a star, CTE); NULL values kept; NULL UNION 1, CAST(NULL AS SIGNED/CHAR), COALESCE(NULL, 1) and a nullable INT column keep their types; column names, types and rows pinned | same | same (before #89: VARCHAR, since the column had no declared type and no value) | none (shared expectation) | live | P02-NULL-LITERAL-TYPE | #89 |
| Expression labels beside ungrouped derived stars (closed by #90) | an unaliased expression beside a star in an ungrouped SELECT over a derived table is named after its text, with and without rows, qualified and unqualified stars, a union derived table, WHERE, LIMIT and positional ORDER BY over the expanded list; aliases and duplicate names kept; column names, types and rows pinned | same | same (before #90: expr) | none (shared expectation) | live | P02-DERIVED-STAR-EXPR-LABEL | #90 |
| Positional ORDER BY after a star in ungrouped derived queries (closed by #92) | ORDER BY n counts n over the columns after star expansion (inside and after the expansion, a number item, chained and DESC keys, * and x.*), aliases and expressions sorted by their own rules, no-star and grouped controls, union derived table, LIMIT; positions past the expanded list and 0 are 1054 with and without rows; column names, types and rows pinned | same | same (before #92: sorted by the n-th written item) | none (shared expectation) | live | P02-DERIVED-STAR-ORDER-POSITION | #92 |
| Expression labels beside stars over base tables, joins and inlined CTEs/views (closed by #93) | an unaliased expression beside a star is named after its text with and without rows, qualified and bare stars, a star after an expression, comma/INNER/LEFT/USING/NATURAL joins, an INVISIBLE column, UNION ALL branches; aliases and duplicate names kept; column names, types and rows pinned | same | same (before #93: expr or CONCAT()) | none (shared expectation) | live | P02-STAR-EXPR-LABEL | #93 |
| Positional ORDER BY after a star over base tables, joins and inlined CTEs/views (closed by #95) | ORDER BY n counts expanded columns: bare/qualified stars, expressions and constants around a star, chained keys, DESC, LIMIT/OFFSET, PK and index walks, INNER/USING/LEFT joins, CTE, view, derived table, UNION; 1054 past the expanded columns with and without rows; rows pinned in order | same | same (before #95: sorted by the n-th written item) | none (shared expectation) | live | P02-STAR-ORDER-POSITION | #95 |
| Bare ORDER BY name of an expression alias next to a star or a column of that name (closed by #96) | The expression alias wins: plain/qualified stars and no star, DESC, secondary keys, LIMIT/OFFSET, PK and index walks, qualified names and both ordinals stay columns/slots, expressions over the name read the column, window, subquery, DISTINCT, INNER/USING joins, CTE, derived table; columns, types and rows
| Unaliased window expression beside a star (closed by #94, fixed by #93) | Named after its text over evaluated derived tables, evaluated views, an inlined CTE and a base table: qualified/bare stars, a window item before the star, aliases, case and spacing as written, a named window extended in OVER (...), empty results, a star-free control; columns, types and rows
| COUNT window types without rows (closed by #70) | COUNT(*) and COUNT(expr) OVER (...) are BIGINT NOT NULL whatever the rows: empty base tables, derived tables and evaluated views (also next to GROUP BY and aggregates), populated inputs with a NULL value and a NULL argument; ROW_NUMBER, SUM windows and the aggregate COUNT are controls; columns, types and rows pinned | same | same (before #70: typed from the values, so an empty result and every COM_STMT_PREPARE probe declared VARCHAR) | none (shared expectation) | live | P02-COUNT-WINDOW-TYPE | #70 |
| SUM/AVG windows over grouped integer MIN/MAX (closed by #66) | SUM and AVG OVER (...) of a grouped MIN/MAX of an INT, BIGINT or SMALLINT column are DECIMAL, like SUM/AVG of the integer itself, over base tables (WHERE, HAVING, PARTITION BY), a derived table and an evaluated view, populated and empty; DOUBLE and DECIMAL inputs, plain SUM/AVG windows, the grouped MAX and COUNT windows are controls; columns, types and rows pinned | same | same (before #66: typed from the values, BIGINT or DOUBLE, VARCHAR with no rows and in every COM_STMT_PREPARE probe) | none (shared expectation) | live | P02-GROUPED-AGGREGATE-WINDOW-TYPE | #66 |
| Qualified stars naming no source (closed by #74) | a qualified star naming no table of its SELECT's FROM clause is 1051 before anything is read and before unknown columns, over base tables, joins, grouped/HAVING/windowed queries, derived tables, views, CTEs, nested derived tables and set operation branches, populated and empty; an aliased table answers to its alias only, and an existing table outside the FROM clause is unknown; visible qualifiers, the EXISTS select list, a missing table (1146 first) and DROP TABLE's 1051 are controls; query blocks bind in MySQL's order and the first error wins (UNION branches left to right, derived tables and referenced CTEs before their block, a block's clauses from USING to windows, a set operation's ORDER BY, an unreferenced bad CTE never bound; audit #602); codes pinned (the wire test checks the bare 'Unknown table 'y'' text) | same | same (before #74: no columns, a derived source's columns or NULL; the grouped derived path sent 'p.y'; before the #602 fix a bad star anywhere was the statement's 1051, also over an earlier block's 1054 and in an unreferenced CTE) | none (shared expectation) | live | P02-UNKNOWN-STAR-TABLE | #74 |
| SQL PREPARE name binding (closed by #61) | `PREPARE s FROM '<SELECT>'` refuses an unknown column (1054: select list, WHERE, ORDER BY, GROUP BY, qualified, with a placeholder) and a name two sources share (1052: a USING join's merged name next to an ON join, its window partition, a window in a nested query, a plain ON join) before EXECUTE and with empty tables; a missing table is 1146 first; a failed PREPARE leaves no statement of its name, also replacing one, so EXECUTE is 1243; valid statements from a literal or a session variable (placeholders, windows, an empty table, a derived table, a join, a session temporary table) execute and deallocate, and a temporary table dropped after PREPARE is 1146 at EXECUTE; codes pinned (the wire test checks MySQL's messages) | same | same (before #61: every error form was stored and failed at EXECUTE, a failed PREPARE kept the old statement, and EXECUTE of a temporary-table SELECT was 1146) | none (shared expectation) | live | P02-SQL-PREPARE-BINDING | #61 |
| `SHOW MASTER STATUS` removed, `SHOW BINARY LOG STATUS` added (8.2.0 added; 8.4.0 removed) | MASTER: binlog row; BINARY LOG: 1064 | MASTER: 1064; BINARY LOG: binlog row | both: empty result with MySQL's columns | both | live probe (binlog positions vary, not pinned) | - | #32 |

### Source-reviewed only (8.1.0-8.3.0, 8.4.0)

Sources: [8.1.0](https://dev.mysql.com/doc/relnotes/mysql/8.4/en/news-8-1-0.html),
[8.2.0](https://dev.mysql.com/doc/relnotes/mysql/8.4/en/news-8-2-0.html),
[8.3.0](https://dev.mysql.com/doc/relnotes/mysql/8.4/en/news-8-3-0.html),
[8.4.0](https://dev.mysql.com/doc/relnotes/mysql/8.4/en/news-8-4-0.html),
[What is new in 8.4](https://dev.mysql.com/doc/refman/8.4/en/mysql-nutshell.html),
[8.4 keywords](https://dev.mysql.com/doc/refman/8.4/en/keywords.html),
[8.0.46](https://dev.mysql.com/doc/relnotes/mysql/8.0/en/news-8-0-46.html)
(2026-04-21; its notes list no changes in these categories).

| Release | Change | Kind | Evidence | Owner |
| --- | --- | --- | --- | --- |
| 8.1.0 | `EXPLAIN FORMAT=JSON INTO @var` | documentation-only (EXPLAIN output not compared) | source | - |
| 8.1.0 | `mysql` client comments on by default; `--tls-sni-servername`; automatic reconnect (`MYSQL_OPT_RECONNECT`) deprecated | documentation-only (client tools) | source | - |
| 8.2.0 | Client library defaults to `mysql_native_password` when the server lacks pluggable authentication | documentation-only (client side) | source | #20 |
| 8.2.0 | `WAIT_UNTIL_SQL_THREAD_AFTER_GTIDS()` removed | documentation-only (not tested) | source | - |
| 8.2.0 | `Com_show_master_status` renamed `Com_show_binary_log_status`; `RESET MASTER`, `SHOW MASTER LOGS`, `PURGE MASTER LOGS` deprecated (removed in 8.4.0) | documentation-only (not tested) | source | #29/#30 |
| 8.2.0 | `%`/`_` wildcards in database-level grants deprecated | documentation-only (not tested) | source | - |
| 8.2.0 | `EXPLAIN ... FOR SCHEMA` | documentation-only (EXPLAIN output not compared) | source | - |
| 8.2.0 | `INFORMATION_SCHEMA.PROCESSLIST` deprecated | documentation-only (not tested) | source | #22 |
| 8.3.0 | `FLUSH HOSTS` removed | documentation-only (not tested) | source | - |
| 8.3.0 | `explain_json_format_version` added; `binlog_transaction_dependency_tracking` default WRITESET | documentation-only (not tested) | source | - |
| 8.3.0 | `COM_PROCESS_KILL`, `COM_PROCESS_INFO`, `COM_REFRESH`, `COM_SHUTDOWN` and their C API functions removed, then restored in 8.4.0 | documentation-only (not observable through go-sql-driver) | source | #31 |
| 8.4.0 | Replication statements removed (`START SLAVE`, `SHOW SLAVE STATUS`, `CHANGE MASTER TO`, `RESET MASTER`, ...) | documentation-only (not tested) | source | #29/#30 |
| 8.4.0 | `INFORMATION_SCHEMA.TABLESPACES` removed; `ENGINE` refused in `DROP/ALTER TABLESPACE` | documentation-only (not tested) | source | - |
| 8.4.0 | Column prefixes in a partitioning key refused | documentation-only (not tested) | source | #26 |
| 8.4.0 | `SET_USER_ID` in GRANT a syntax error | documentation-only (not tested) | source | - |
| 8.4.0 | EXPLAIN no longer schema-qualifies aliased tables | documentation-only (EXPLAIN output not compared) | source | - |
| 8.4.0 | InnoDB server defaults changed (adaptive hash index off, `innodb_io_capacity`, `innodb_log_buffer_size`, ...) | documentation-only (storage engine internals) | source | - |
| 8.4.13 | `VERSION_WITH_UPDATE()` / `@@version_with_update` report the four-part version | MySQL-version difference (8.4.13: 8.4.13.1; 8.0.46: 1305; CobaltDB: 1305) | live (identity check of every run) | - |

The authentication handshake plugin is not compared. The runner authenticates
as MySQL's root account with go-sql-driver and does not record the plugin
announced in the handshake. Authentication rows cover the server variables and
`information_schema.PLUGINS` only. Packet-level evidence belongs to #20.
