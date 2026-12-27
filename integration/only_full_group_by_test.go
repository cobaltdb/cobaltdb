package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	"github.com/go-sql-driver/mysql"
)

// MySQL sessions enforce ONLY_FULL_GROUP_BY (in MySQL 8.4's default
// sql_mode): a grouped query's SELECT list and ORDER BY may name only
// grouped expressions, aggregates, ANY_VALUE and columns functionally
// dependent on the GROUP BY columns (keys: PRIMARY KEY and UNIQUE NOT NULL
// or made NOT NULL by a null-rejecting condition,
// equalities of WHERE and inner join conditions, the preserved side's
// equalities of a LEFT JOIN, columns a WHERE AND-chain fixes to one value),
// else 1055; an aggregated query without GROUP BY may not name other
// columns in its SELECT list, else 1140. MySQL checks when it prepares the
// statement, so empty tables, WHERE 1=0, LIMIT 0 and COM_STMT_PREPARE fail
// too (https://dev.mysql.com/doc/refman/8.4/en/group-by-handling.html,
// https://dev.mysql.com/doc/refman/8.4/en/group-by-functional-dependence.html).
// The wanted results are MySQL 8.4.13's and 8.0.46's (the same on both),
// recorded over the wire with database p; an error is "code message".

var onlyFullGroupBySetup = []string{
	`CREATE TABLE g (id INT PRIMARY KEY, label VARCHAR(20), n INT, u INT NOT NULL, nu INT, UNIQUE KEY uk (u), UNIQUE KEY unu (nu))`,
	`INSERT INTO g VALUES (1,'one',10,100,1000),(2,'two',20,200,NULL),(3,'one',30,300,NULL)`,
	`CREATE TABLE c2 (a INT NOT NULL, b INT NOT NULL, x INT, PRIMARY KEY (a,b))`,
	`INSERT INTO c2 VALUES (1,1,5),(1,2,6),(2,1,7)`,
	`CREATE TABLE cu (a INT NOT NULL, b INT NOT NULL, x INT, UNIQUE KEY k (a,b))`,
	`INSERT INTO cu VALUES (1,1,5),(1,2,6)`,
	`CREATE TABLE pre (id INT, s VARCHAR(20) NOT NULL, x INT, UNIQUE KEY ps (s(3)))`,
	`INSERT INTO pre VALUES (1,'abc1',1),(2,'xyz2',2)`,
	`CREATE TABLE ch (cid INT PRIMARY KEY, gid INT, v INT)`,
	`INSERT INTO ch VALUES (1,1,5),(2,1,6),(3,2,7)`,
	`CREATE TABLE e (id INT PRIMARY KEY, label VARCHAR(20))`,
	`CREATE TABLE t9i (a INT, b VARCHAR(20))`,
}

var onlyFullGroupByCases = []struct{ sql, want string }{
	// The SELECT list (window arguments included) is reported first, then
	// ORDER BY, then the window specifications.
	{`SELECT id, SUM(n) OVER (ORDER BY id), AVG(n) FROM g`, "1140 In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'p.g.id'; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT AVG(n), SUM(n) OVER (PARTITION BY id) FROM g`, "1140 In aggregated query without GROUP BY, expression #2 of SELECT list contains nonaggregated column 'p.g.n'; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT AVG(n), ROW_NUMBER() OVER (ORDER BY id) FROM g`, "1140 In aggregated query without GROUP BY, expression #1 of PARTITION BY or ORDER BY clause of window '<unnamed window>' contains nonaggregated column 'p.g.id'; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, ROW_NUMBER() OVER (ORDER BY id) FROM g GROUP BY label ORDER BY n`, "1055 Expression #1 of ORDER BY clause is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, SUM(n) OVER (ORDER BY id) FROM g GROUP BY label`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	// A nullable UNIQUE column a WHERE (or an outer join's ON, for its
	// null-supplying table) rejects NULL for is a key.
	{`SELECT nu, label FROM g WHERE nu IS NOT NULL GROUP BY nu`, "1000|one"},
	{`SELECT nu, label FROM g WHERE nu > 0 GROUP BY nu`, "1000|one"},
	{`SELECT nu, label FROM g WHERE nu NOT BETWEEN 1 AND 2 GROUP BY nu`, "1000|one"},
	{`SELECT nu, label FROM g WHERE nu > 0 OR id = 2 GROUP BY nu`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.label' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT g.nu, g.label FROM ch LEFT JOIN g ON g.nu = ch.gid * 1000 GROUP BY g.nu ORDER BY g.nu`, "NULL|NULL;1000|one"},
	{`SELECT label, COUNT(*) FROM g`, "1140 In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'p.g.label'; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, COUNT(*) FROM g WHERE 1=0`, "1140 In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'p.g.label'; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, COUNT(*) FROM e`, "1140 In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'p.e.label'; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, COUNT(*) FROM g LIMIT 0`, "1140 In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'p.g.label'; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT COUNT(*) FROM g ORDER BY label`, "3"},
	{`SELECT COUNT(*) AS c FROM g HAVING c > 0`, "3"},
	{`SELECT ANY_VALUE(label), COUNT(*) FROM g`, "one|3"},
	{`SELECT ANY_VALUE(label) FROM g ORDER BY id`, "one;two;one"},
	{`SELECT label, COUNT(*) FROM g WHERE label = 'one'`, "one|2"},
	{`SELECT label, n, COUNT(*) FROM g WHERE label = 'one' AND n = 10`, "one|10|1"},
	{`SELECT label, COUNT(*) FROM g WHERE label = 'one' OR label = 'two'`, "1140 In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'p.g.label'; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, n, COUNT(*) FROM g WHERE label = 'one' OR n = 10`, "1140 In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'p.g.label'; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, COUNT(*) FROM g WHERE 'one' = label`, "one|2"},
	{`SELECT label, COUNT(*) FROM g WHERE label IN ('one')`, "one|2"},
	{`SELECT label, COUNT(*) FROM g WHERE label <=> 'one'`, "1140 In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'p.g.label'; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, COUNT(*) FROM g WHERE label = LOWER('ONE')`, "one|2"},
	{`SELECT label, COUNT(*) FROM g WHERE label IS NULL`, "1140 In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'p.g.label'; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT n, COUNT(*) FROM g WHERE label = 'one' AND n = id`, "1140 In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'p.g.n'; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT id, label FROM g GROUP BY id`, "1|one;2|two;3|one"},
	{`SELECT u, label FROM g GROUP BY u`, "100|one;200|two;300|one"},
	{`SELECT nu, label FROM g GROUP BY nu`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.label' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, n FROM g GROUP BY label`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, MAX(n) FROM g GROUP BY label`, "one|30;two|20"},
	{`SELECT label AS l, COUNT(*) FROM g GROUP BY l`, "one|2;two|1"},
	{`SELECT label AS l, n FROM g GROUP BY l`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label FROM g GROUP BY 1`, "one;two"},
	{`SELECT label, n FROM g GROUP BY 1`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT UPPER(label), COUNT(*) FROM g GROUP BY UPPER(label)`, "ONE|2;TWO|1"},
	{`SELECT UPPER(label), label FROM g GROUP BY UPPER(label)`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.label' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label FROM g GROUP BY UPPER(label)`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.label' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT n + 1 FROM g GROUP BY n`, "11;21;31"},
	{`SELECT n + 1 FROM g GROUP BY n + 1`, "11;21;31"},
	{`SELECT n FROM g GROUP BY n + 1`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, COUNT(*) FROM g GROUP BY label ORDER BY n`, "1055 Expression #1 of ORDER BY clause is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, COUNT(*) FROM g GROUP BY label ORDER BY COUNT(*)`, "two|1;one|2"},
	{`SELECT label, COUNT(*) AS c FROM g GROUP BY label ORDER BY c`, "two|1;one|2"},
	{`SELECT label, COUNT(*) FROM g GROUP BY label ORDER BY 2`, "two|1;one|2"},
	{`SELECT label, COUNT(*) FROM g GROUP BY label HAVING MAX(n) > 1`, "one|2;two|1"},
	{`SELECT x, COUNT(*) FROM c2 GROUP BY a, b`, "5|1;6|1;7|1"},
	{`SELECT x, COUNT(*) FROM c2 GROUP BY a`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.c2.x' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT x FROM cu GROUP BY a, b`, "5;6"},
	{`SELECT x FROM pre GROUP BY s`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.pre.x' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT g.label, COUNT(*) FROM g JOIN ch ON ch.gid = g.id GROUP BY g.id`, "one|2;two|1"},
	{`SELECT g.label, COUNT(*) FROM g JOIN ch ON ch.gid = g.id GROUP BY ch.gid`, "one|2;two|1"},
	{`SELECT g.label, COUNT(*) FROM g, ch WHERE ch.gid = g.id GROUP BY ch.gid`, "one|2;two|1"},
	{`SELECT ch.v FROM g JOIN ch ON ch.gid = g.id GROUP BY g.id`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.ch.v' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT g.label FROM ch LEFT JOIN g ON g.id = ch.gid GROUP BY ch.gid`, "one;two"},
	{`SELECT ch.v FROM g LEFT JOIN ch ON ch.gid = g.id GROUP BY ch.cid`, "6;5;7;NULL"},
	{`SELECT g.label FROM g LEFT JOIN ch ON ch.gid = g.id GROUP BY ch.cid`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.label' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT g.label FROM g LEFT JOIN ch ON ch.gid = g.id WHERE ch.cid = 1 GROUP BY ch.gid`, "one"},
	{`SELECT g.label FROM ch LEFT JOIN g ON g.id = ch.gid AND g.n > 0 GROUP BY ch.gid`, "one;two"},
	{`SELECT g.label FROM ch LEFT JOIN g ON g.id = ch.gid OR g.n = 1 GROUP BY ch.gid`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.label' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT g.label FROM ch RIGHT JOIN g ON g.id = ch.gid GROUP BY g.id`, "one;two;one"},
	{`SELECT x.label FROM g x GROUP BY x.id`, "one;two;one"},
	{`SELECT label FROM g x GROUP BY x.n`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.x.label' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, ROW_NUMBER() OVER (ORDER BY n) FROM g GROUP BY label`, "1055 Expression #1 of PARTITION BY or ORDER BY clause of window '<unnamed window>' is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, SUM(n) OVER () FROM g GROUP BY label`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, COUNT(*) FROM g GROUP BY label WITH ROLLUP`, "one|2;two|1;NULL|3"},
	{`SELECT label, n, COUNT(*) FROM g GROUP BY label WITH ROLLUP`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT id, label, COUNT(*) FROM g GROUP BY id WITH ROLLUP`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.label' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT d.id, d.label FROM (SELECT id, label FROM g) d GROUP BY d.id`, "1|one;2|two;3|one"},
	{`SELECT label, (SELECT COUNT(*) FROM ch) FROM g GROUP BY label`, "one|3;two|3"},
	{`SELECT label, (SELECT MAX(v) FROM ch WHERE ch.gid = g.n) FROM g GROUP BY label`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT COUNT(*), (SELECT label FROM g LIMIT 1) FROM g`, "3|one"},
	{`SELECT (SELECT COUNT(*) FROM ch WHERE ch.gid = g.id) FROM g GROUP BY label`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.id' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT id, COUNT(*) FROM g WHERE id = 1`, "1|1"},
	{`SELECT label, COUNT(*) FROM g GROUP BY id, label`, "one|1;two|1;one|1"},
	{`SELECT g.*, COUNT(*) FROM g GROUP BY id`, "1|one|10|100|1000|1;2|two|20|200|NULL|1;3|one|30|300|NULL|1"},
	{`SELECT *, COUNT(*) FROM g GROUP BY label`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.id' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, COUNT(*) FROM g GROUP BY id HAVING label <> ''`, "one|1;two|1;one|1"},
	{`SELECT label, COUNT(*) FROM g GROUP BY label ORDER BY UPPER(label)`, "one|2;two|1"},
	{`SELECT label, COUNT(*) FROM g GROUP BY label ORDER BY UPPER(n)`, "1055 Expression #1 of ORDER BY clause is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, COUNT(*) FROM g GROUP BY label ORDER BY label DESC, n`, "1055 Expression #2 of ORDER BY clause is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, COUNT(*) FROM g GROUP BY label ORDER BY g.n`, "1055 Expression #1 of ORDER BY clause is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, MAX(n) AS m FROM g GROUP BY label HAVING m > 0 ORDER BY m`, "two|20;one|30"},
	{`SELECT label, n FROM g GROUP BY label ORDER BY label`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT n AS label, COUNT(*) FROM g GROUP BY label`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT n AS label FROM g GROUP BY n ORDER BY label`, "10;20;30"},
	{`SELECT d.a, COUNT(*) FROM (SELECT 1 AS a, n FROM g) d`, "1|3"},
	{`SELECT d.label, COUNT(*) FROM (SELECT label FROM g WHERE label = 'one') d`, "one|2"},
	{`SELECT label, COUNT(*) FROM g WHERE label = 'one' AND (n = 1 OR n = 2)`, "NULL|0"},
	{`SELECT n, COUNT(*) FROM g JOIN ch ON ch.v = 5 AND g.n = ch.v`, "NULL|0"},
	{`SELECT g.label, COUNT(*) FROM g JOIN ch ON g.id = 1`, "one|3"},
	{`SELECT label, (SELECT n FROM ch LIMIT 1) FROM g GROUP BY label`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, EXISTS (SELECT 1 FROM ch WHERE ch.gid = g.n) FROM g GROUP BY label`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label FROM g GROUP BY label HAVING COUNT(*) > 0 AND label IN (SELECT label FROM g WHERE n > 5)`, "one;two"},
	{`SELECT label, COUNT(*) FROM g GROUP BY label ORDER BY (SELECT 1)`, "one|2;two|1"},
	{`SELECT label, COUNT(*) FROM g GROUP BY label ORDER BY id`, "1055 Expression #1 of ORDER BY clause is not in GROUP BY clause and contains nonaggregated column 'p.g.id' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT id, COUNT(*) FROM g GROUP BY id ORDER BY label`, "1|1;3|1;2|1"},
	{`SELECT label, COUNT(*) FROM g GROUP BY LOWER(label)`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.label' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT g.id AS gid, label FROM g GROUP BY gid`, "1|one;2|two;3|one"},
	{`SELECT label, COUNT(*) FROM g GROUP BY g.label ORDER BY label`, "one|2;two|1"},
	{"SELECT `label`, COUNT(*) FROM g GROUP BY label", "one|2;two|1"},
	{`SELECT label, COUNT(*) FROM g WHERE n = 10 AND label = n`, "NULL|0"},
	{`SELECT g.label, ch.v FROM g JOIN ch ON ch.gid = g.id GROUP BY g.id, ch.cid`, "one|5;one|6;two|7"},
	{`SELECT ch.v FROM g LEFT JOIN ch ON ch.gid = g.id GROUP BY g.id, ch.cid`, "6;5;7;NULL"},
	{`SELECT label, COUNT(*) FROM g USE INDEX (uk) GROUP BY u`, "one|1;two|1;one|1"},
	{`SELECT x.label, y.label FROM g x JOIN g y ON y.id = x.id GROUP BY x.id`, "one|one;two|two;one|one"},
	{`SELECT x.label, y.label FROM g x JOIN g y ON y.u = x.n GROUP BY x.n`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.x.label' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT x.label, y.label FROM g x JOIN g y USING (id) GROUP BY id`, "one|one;two|two;one|one"},
	{`SELECT label, n, COUNT(*) FROM g GROUP BY label, n WITH ROLLUP`, "one|10|1;one|30|1;one|NULL|2;two|20|1;two|NULL|1;NULL|NULL|3"},
	{`SELECT label, CONCAT(label, 'x'), COUNT(*) FROM g GROUP BY label WITH ROLLUP`, "one|onex|2;two|twox|1;NULL|NULL|3"},
	{`SELECT UPPER(label), COUNT(*) FROM g GROUP BY UPPER(label) WITH ROLLUP`, "ONE|2;TWO|1;NULL|3"},
	{`SELECT label, COUNT(*) FROM g WHERE label = 'one' GROUP BY n`, "one|1;one|1"},
	{`SELECT id, label, COUNT(*) FROM g WHERE id = 1 GROUP BY id WITH ROLLUP`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.label' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	// Second batch (MySQL 8.4.13 and 8.0.46 agree): outer join constants,
	// expression equalities, NOT (a <> b), nested and derived blocks,
	// windows of implicit groups, CTE main queries and UNION branches.
	{`SELECT label FROM g WHERE EXISTS (SELECT n FROM g g2 WHERE g2.id = g.id GROUP BY label)`, "one;two;one"},
	{`SELECT g.label FROM ch JOIN g ON g.id = ch.gid + 0 GROUP BY ch.gid`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.label' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT g.label FROM ch LEFT JOIN g ON g.id = ch.gid + 0 GROUP BY ch.gid`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.label' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, COUNT(*) FROM g WHERE id = n - 9 GROUP BY n`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.label' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label FROM g HAVING COUNT(*) > 0`, "1140 In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'p.g.label'; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT g.label FROM ch LEFT JOIN g ON g.id = 1 GROUP BY ch.gid`, "one;one"},
	{`SELECT g.label FROM ch LEFT JOIN g ON g.id = ch.gid WHERE g.n > 0 GROUP BY ch.cid`, "one;one;two"},
	{`SELECT g.label FROM ch LEFT JOIN g ON g.id = ch.gid JOIN ch c3 ON c3.gid = g.id GROUP BY ch.gid`, "one;two"},
	{`SELECT (SELECT n FROM g g2 GROUP BY label LIMIT 1) FROM ch`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g2.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT * FROM (SELECT label, n FROM g GROUP BY label) d`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT COUNT(*), ROW_NUMBER() OVER (ORDER BY n) FROM g`, "1140 In aggregated query without GROUP BY, expression #1 of PARTITION BY or ORDER BY clause of window '<unnamed window>' contains nonaggregated column 'p.g.n'; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT COUNT(*), SUM(n) OVER () FROM g`, "1140 In aggregated query without GROUP BY, expression #2 of SELECT list contains nonaggregated column 'p.g.n'; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, MAX(n) AS m FROM g GROUP BY label ORDER BY m + 1`, "two|20;one|30"},
	{`SELECT x FROM c2 GROUP BY b, a`, "5;6;7"},
	{`SELECT label, (SELECT COUNT(*) FROM ch WHERE ch.gid = g.id) FROM g GROUP BY id`, "one|2;two|1;one|0"},
	{`WITH c AS (SELECT 1 AS k) SELECT label, n FROM g GROUP BY label`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, n FROM g GROUP BY label UNION SELECT 'x', 1`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT 'x', 1 UNION SELECT label, n FROM g GROUP BY label`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, COUNT(*) FROM g WHERE label IN (LOWER('ONE'))`, "one|2"},
	{`SELECT label, COUNT(*) FROM g WHERE label = 'one' AND label = n`, "NULL|0"},
	{`SELECT g.label, ch.v FROM g JOIN ch ON ch.gid = g.id WHERE ch.cid = 1 GROUP BY g.n`, "one|5"},
	{`SELECT label, n FROM g WHERE n = 10 GROUP BY label`, "one|10"},
	{`SELECT label, n FROM g WHERE 10 = n GROUP BY label`, "one|10"},
	{`SELECT label, n FROM g WHERE n = 10 OR n = 20 GROUP BY label`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, n FROM g WHERE n IN (10, 20) GROUP BY label`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, n FROM g WHERE NOT (n <> 10) GROUP BY label`, "one|10"},
	{`SELECT x.label, COUNT(*) FROM g x JOIN g y ON x.id = y.id WHERE y.id = 1`, "one|1"},
	{`SELECT label, n, u FROM g GROUP BY u, label`, "one|10|100;two|20|200;one|30|300"},
	{`SELECT label FROM g GROUP BY nu, u`, "one;two;one"},
	{`SELECT a.x FROM cu a GROUP BY a.a`, "1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.a.x' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, CASE WHEN label = 'one' THEN 1 ELSE n END FROM g GROUP BY label`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT label, COALESCE(label, n) FROM g GROUP BY label`, "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT DISTINCT label, MAX(n) FROM g GROUP BY label ORDER BY label`, "one|30;two|20"},
	{`SELECT label AS n, COUNT(*) FROM g GROUP BY label ORDER BY n`, "one|2;two|1"},
	{`SELECT label, COUNT(*) FROM g GROUP BY label ORDER BY ANY_VALUE(n)`, "one|2;two|1"},
	{`SELECT label, ANY_VALUE(n) + 1 FROM g GROUP BY label`, "one|11;two|21"},
	{`SELECT label, n FROM g GROUP BY label, n ORDER BY id`, "1055 Expression #1 of ORDER BY clause is not in GROUP BY clause and contains nonaggregated column 'p.g.id' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"},
	{`SELECT y.label FROM g x LEFT JOIN g y USING (id) GROUP BY id`, "one;two;one"},
}

func onlyFullGroupByServer(t *testing.T) (*sql.DB, context.Context) {
	t.Helper()
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = edb.Close() })
	srv := protocol.NewMySQLServer(edb, "8.4.0-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/p?timeout=3s&readTimeout=30s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	t.Cleanup(cancel)
	for _, q := range onlyFullGroupBySetup {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	return db, ctx
}

// groupRows reads every row as "a|b" strings joined by ";" (NULL as NULL),
// sorted unless the statement orders them.
func groupRows(rows *sql.Rows, ordered bool) (string, error) {
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		return "", err
	}
	var out []string
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]interface{}, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return "", err
		}
		parts := make([]string, len(cols))
		for i, v := range vals {
			parts[i] = "NULL"
			if v.Valid {
				parts[i] = v.String
			}
		}
		out = append(out, strings.Join(parts, "|"))
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	if !ordered {
		sort.Strings(out)
	}
	return strings.Join(out, ";"), nil
}

func sortedRows(s string, ordered bool) string {
	if ordered || s == "" {
		return s
	}
	parts := strings.Split(s, ";")
	sort.Strings(parts)
	return strings.Join(parts, ";")
}

// groupErr renders err as "code message" (MySQL errors) with SQLSTATE
// 42000 required for 1055 and 1140.
func groupErr(err error) string {
	var me *mysql.MySQLError
	if !errors.As(err, &me) {
		return "error " + err.Error()
	}
	s := strconv.Itoa(int(me.Number)) + " " + me.Message
	if (me.Number == 1055 || me.Number == 1140) && string(me.SQLState[:]) != "42000" {
		s += " (SQLSTATE " + string(me.SQLState[:]) + ", want 42000)"
	}
	return s
}

func isGroupError(want string) bool {
	return strings.HasPrefix(want, "1055 ") || strings.HasPrefix(want, "1140 ")
}

// Text queries and actual prepared statements: an invalid statement fails
// at COM_STMT_PREPARE (go-sql-driver's Prepare sends only that command),
// before any execution; a valid one prepares and executes with MySQL's
// rows.
func TestOnlyFullGroupByOverWire(t *testing.T) {
	db, ctx := onlyFullGroupByServer(t)
	db.SetMaxOpenConns(1)
	for _, tc := range onlyFullGroupByCases {
		ordered := strings.Contains(tc.sql, "ORDER BY")
		want := tc.want
		if !isGroupError(want) {
			want = sortedRows(want, ordered)
		}
		var got string
		rows, err := db.QueryContext(ctx, tc.sql)
		if err == nil {
			got, err = groupRows(rows, ordered)
		}
		if err != nil {
			got = groupErr(err)
		}
		if got != want {
			t.Errorf("query %s\n got %s\nwant %s", tc.sql, got, want)
		}

		stmt, err := db.PrepareContext(ctx, tc.sql)
		if isGroupError(tc.want) {
			if err == nil {
				_ = stmt.Close()
				t.Errorf("prepare %s: succeeded, want %s from COM_STMT_PREPARE", tc.sql, tc.want)
			} else if got := groupErr(err); got != tc.want {
				t.Errorf("prepare %s\n got %s\nwant %s", tc.sql, got, tc.want)
			}
			continue
		}
		if err != nil {
			t.Errorf("prepare %s: %v", tc.sql, err)
			continue
		}
		rows, err = stmt.QueryContext(ctx)
		if err == nil {
			got, err = groupRows(rows, ordered)
		}
		_ = stmt.Close()
		if err != nil {
			got = groupErr(err)
		}
		if got != want {
			t.Errorf("execute %s\n got %s\nwant %s", tc.sql, got, want)
		}
	}

	for _, q := range onlyFullGroupByAccepted {
		if err := queryError(ctx, db, q); err != nil {
			t.Errorf("query %s: %v", q, err)
		}
		if stmt, err := db.PrepareContext(ctx, q); err != nil {
			t.Errorf("prepare %s: %v", q, err)
		} else {
			_ = stmt.Close()
		}
	}

	// INSERT ... SELECT checks its query (MySQL also refuses it at
	// COM_STMT_PREPARE, which here prepares DML without running the query).
	for _, q := range []string{`INSERT INTO t9i SELECT n, label FROM g GROUP BY n`, `INSERT INTO t9i SELECT nu, label FROM g GROUP BY nu`} {
		const want = "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.label' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"
		if _, err := db.ExecContext(ctx, q); err == nil || groupErr(err) != want {
			t.Errorf("%s: %v, want %s", q, err, want)
		}
	}

	// A placeholder is no constant: label = ? does not fix label to one
	// value, so the statement fails when it is prepared (MySQL's text
	// protocol refuses ? itself, 1064).
	const ph = `SELECT label, COUNT(*) FROM g WHERE label = ?`
	const phWant = "1140 In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'p.g.label'; this is incompatible with sql_mode=only_full_group_by"
	if stmt, err := db.PrepareContext(ctx, ph); err == nil {
		_ = stmt.Close()
		t.Errorf("prepare %s: succeeded, want %s", ph, phWant)
	} else if got := groupErr(err); got != phWant {
		t.Errorf("prepare %s\n got %s\nwant %s", ph, got, phWant)
	}
}

// onlyFullGroupByAccepted are accepted by MySQL 8.4 and 8.0 under
// ONLY_FULL_GROUP_BY, but return other rows here, so only the absence of an
// error is compared. MySQL drops the GROUP BY of an IN subquery without
// aggregates or HAVING before checking it (one;one;two); the engine still
// groups it (one;two).
var onlyFullGroupByAccepted = []string{
	`SELECT label FROM g WHERE n IN (SELECT n FROM g GROUP BY label)`,
	`SELECT label FROM g WHERE EXISTS (SELECT n FROM g g2 WHERE g2.id = g.id GROUP BY label)`,
}

// onlyFullGroupByRelaxed are rejected under ONLY_FULL_GROUP_BY and run
// without it (MySQL picks any value of the group, so only the absence of
// an error is compared).
var onlyFullGroupByRelaxed = []string{
	`SELECT label, COUNT(*) FROM g`,
	`SELECT label, COUNT(*) FROM e`,
	`SELECT label, COUNT(*) FROM g LIMIT 0`,
	`SELECT label, n FROM g GROUP BY label`,
	`SELECT nu, label FROM g GROUP BY nu`,
	`SELECT x FROM pre GROUP BY s`,
	`SELECT g.label FROM g LEFT JOIN ch ON ch.gid = g.id GROUP BY ch.cid`,
	`SELECT label, COUNT(*) FROM g GROUP BY label ORDER BY n`,
	`SELECT id, label, COUNT(*) FROM g GROUP BY id WITH ROLLUP`,
}

func queryError(ctx context.Context, q interface {
	QueryContext(context.Context, string, ...interface{}) (*sql.Rows, error)
}, s string) error {
	rows, err := q.QueryContext(ctx, s)
	if err != nil {
		return err
	}
	for rows.Next() {
	}
	err = rows.Err()
	_ = rows.Close()
	return err
}

// The check follows the session's effective sql_mode: off after SET
// sql_mode without ONLY_FULL_GROUP_BY (also for prepared statements), on
// again with SET sql_mode = DEFAULT or a mode naming it, and per session:
// one connection's relaxed mode does not relax another's.
func TestOnlyFullGroupByFollowsSessionMode(t *testing.T) {
	db, ctx := onlyFullGroupByServer(t)
	relaxed, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer relaxed.Close()
	strict, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer strict.Close()
	if _, err := relaxed.ExecContext(ctx, `SET SESSION sql_mode = 'STRICT_TRANS_TABLES'`); err != nil {
		t.Fatal(err)
	}
	for _, q := range onlyFullGroupByRelaxed {
		if err := queryError(ctx, relaxed, q); err != nil {
			t.Errorf("relaxed session: %s: %v", q, err)
		}
		if stmt, err := relaxed.PrepareContext(ctx, q); err != nil {
			t.Errorf("relaxed session: prepare %s: %v", q, err)
		} else {
			rows, err := stmt.QueryContext(ctx)
			if err == nil {
				_, err = groupRows(rows, true)
			}
			if err != nil {
				t.Errorf("relaxed session: execute %s: %v", q, err)
			}
			_ = stmt.Close()
		}
		if err := queryError(ctx, strict, q); err == nil || !isGroupError(groupErr(err)) {
			t.Errorf("default session: %s: %v, want 1055/1140", q, err)
		}
	}
	for _, mode := range []string{`DEFAULT`, `'ONLY_FULL_GROUP_BY'`, `'ANSI'`, `'TRADITIONAL,ONLY_FULL_GROUP_BY'`} {
		if _, err := relaxed.ExecContext(ctx, `SET SESSION sql_mode = `+mode); err != nil {
			t.Fatal(err)
		}
		q := `SELECT label, n FROM g GROUP BY label`
		if err := queryError(ctx, relaxed, q); err == nil || !strings.HasPrefix(groupErr(err), "1055 ") {
			t.Errorf("sql_mode %s: %s: %v, want 1055", mode, q, err)
		}
		if _, err := relaxed.ExecContext(ctx, `SET SESSION sql_mode = 'TRADITIONAL'`); err != nil {
			t.Fatal(err)
		}
		if err := queryError(ctx, relaxed, q); err != nil {
			t.Errorf("sql_mode TRADITIONAL after %s: %s: %v", mode, q, err)
		}
	}
}

// Without a MySQL protocol session the embedded API keeps its relaxed
// grouping, whatever the session's sql_mode says.
func TestOnlyFullGroupByEmbeddedUnchanged(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range onlyFullGroupBySetup {
		mustExec(t, db, ctx, q)
	}
	sctx := engine.WithSession(ctx, engine.NewSession())
	for _, c := range []context.Context{ctx, sctx} {
		for _, q := range onlyFullGroupByRelaxed {
			if got := rowsToStr(t, db, c, q); strings.HasPrefix(got, "ERR:") {
				t.Errorf("embedded %s = %s", q, got)
			}
		}
	}
}

// A routine's SET sql_mode is its own: MySQL runs the body under it and
// gives the caller its sql_mode back when the CALL returns (MySQL 8.4.13
// and 8.0.46: setmode_p returns its loose rows, the session stays strict;
// strict_p fails with 1055 when executed).
func TestOnlyFullGroupByRoutineSQLModeScope(t *testing.T) {
	db, ctx := onlyFullGroupByServer(t)
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		`CREATE PROCEDURE setmode_p() BEGIN SET SESSION sql_mode = ''; SELECT label, n FROM g GROUP BY label ORDER BY label; END`,
		`CREATE PROCEDURE strict_p() SELECT label, n FROM g GROUP BY label ORDER BY label`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	rows, err := db.QueryContext(ctx, `CALL setmode_p()`)
	if err != nil {
		t.Fatalf("CALL setmode_p(): %v", err)
	}
	if got, err := groupRows(rows, true); err != nil || got != "one|10;two|20" {
		t.Errorf("CALL setmode_p() = %q, %v; want one|10;two|20", got, err)
	}
	var mode string
	if err := db.QueryRowContext(ctx, `SELECT @@SESSION.sql_mode`).Scan(&mode); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(mode, "ONLY_FULL_GROUP_BY,") {
		t.Errorf("sql_mode after CALL = %q, want the caller's ONLY_FULL_GROUP_BY,...", mode)
	}
	const loose = `SELECT label, n FROM g GROUP BY label`
	if err := queryError(ctx, db, loose); err == nil || !strings.HasPrefix(groupErr(err), "1055 ") {
		t.Errorf("%s after CALL setmode_p(): %v, want 1055", loose, err)
	}
	const want = "1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'p.g.n' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by"
	if err := queryError(ctx, db, `CALL strict_p()`); err == nil || groupErr(err) != want {
		t.Errorf("CALL strict_p(): %v, want %s", err, want)
	}
}
