package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MySQL stores a view's query in a canonical form, which
// information_schema.VIEWS.VIEW_DEFINITION and SHOW CREATE VIEW print and
// schema tools (Liquibase generate-changelog, Atlas) compare: columns
// qualified by their tables, every item named, joins parenthesized,
// count(0), NOT EXISTS as exists(...) is false. CobaltDB printed the text
// as written, and VIEWS printed a subquery as a Go pointer (&{0x...}). The
// canonical text must also load back: a view over a view qualified by the
// inner view's name failed with "column not found: v1.id". Expected
// strings are MySQL 8.4's (its schema renamed to cobaltdb).
func TestViewDefinitionCanonical(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE va (id INT PRIMARY KEY, name VARCHAR(20), amt DECIMAL(10,2))",
		"CREATE TABLE vb (id INT PRIMARY KEY, aid INT, qty INT)",
		"INSERT INTO va VALUES (1, 'ann', 20), (2, 'bob', 3), (3, 'al', NULL)",
		"INSERT INTO vb VALUES (1, 1, 5), (2, 1, 30), (3, 2, 1)",
		"CREATE VIEW v1 AS SELECT id, name FROM va WHERE amt > 10",
		"CREATE VIEW v2 AS SELECT a.id, a.name, SUM(b.qty) AS total, COUNT(*) n FROM va a JOIN vb b ON b.aid = a.id GROUP BY a.id, a.name HAVING total > 1 ORDER BY a.name LIMIT 5",
		"CREATE VIEW v3 AS SELECT UPPER(name) u, amt * 2 AS d, CASE WHEN amt > 5 THEN 'x' ELSE 'y' END c, (SELECT MAX(qty) FROM vb WHERE vb.aid = va.id) m FROM va",
		"CREATE VIEW v4 AS SELECT DISTINCT va.name, vb.qty FROM va LEFT JOIN vb ON vb.aid = va.id WHERE va.id IN (SELECT aid FROM vb) AND NOT EXISTS (SELECT 1 FROM vb x WHERE x.qty > va.amt) ORDER BY 2 DESC LIMIT 3, 10",
		"CREATE VIEW v5 AS SELECT * FROM va",
		"CREATE VIEW v6 AS SELECT id, COUNT(DISTINCT name) cn, COALESCE(amt, 0) z, amt IS NULL isn, name LIKE 'a%' l, id BETWEEN 1 AND 5 b FROM va GROUP BY id, amt, name",
		"CREATE VIEW v7 AS SELECT v1.id, v1.name FROM v1 WHERE v1.id > 0",
		"CREATE VIEW v8 AS SELECT x.id, x.n FROM (SELECT id, name AS n FROM va WHERE amt > 1) x WHERE x.id > 1",
		"CREATE VIEW v9 AS SELECT id, name FROM va UNION ALL SELECT aid, qty FROM vb",
		"CREATE VIEW v10 AS SELECT id, ROW_NUMBER() OVER (PARTITION BY name ORDER BY amt DESC, id) AS rn, SUM(amt) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING) + 1 AS s, RANK() OVER () AS r, LAG(amt, 1, 0) OVER (ORDER BY id RANGE UNBOUNDED PRECEDING) AS l FROM va",
	} {
		mustExec(t, db, ctx, q)
	}
	want := map[string]string{
		"v1":  "select `cobaltdb`.`va`.`id` AS `id`,`cobaltdb`.`va`.`name` AS `name` from `cobaltdb`.`va` where (`cobaltdb`.`va`.`amt` > 10)",
		"v2":  "select `a`.`id` AS `id`,`a`.`name` AS `name`,sum(`b`.`qty`) AS `total`,count(0) AS `n` from (`cobaltdb`.`va` `a` join `cobaltdb`.`vb` `b` on((`b`.`aid` = `a`.`id`))) group by `a`.`id`,`a`.`name` having (`total` > 1) order by `a`.`name` limit 5",
		"v3":  "select upper(`cobaltdb`.`va`.`name`) AS `u`,(`cobaltdb`.`va`.`amt` * 2) AS `d`,(case when (`cobaltdb`.`va`.`amt` > 5) then 'x' else 'y' end) AS `c`,(select max(`cobaltdb`.`vb`.`qty`) from `cobaltdb`.`vb` where (`cobaltdb`.`vb`.`aid` = `cobaltdb`.`va`.`id`)) AS `m` from `cobaltdb`.`va`",
		"v4":  "select distinct `cobaltdb`.`va`.`name` AS `name`,`cobaltdb`.`vb`.`qty` AS `qty` from (`cobaltdb`.`va` left join `cobaltdb`.`vb` on((`cobaltdb`.`vb`.`aid` = `cobaltdb`.`va`.`id`))) where (`cobaltdb`.`va`.`id` in (select `cobaltdb`.`vb`.`aid` from `cobaltdb`.`vb`) and exists(select 1 from `cobaltdb`.`vb` `x` where (`x`.`qty` > `cobaltdb`.`va`.`amt`)) is false) order by `cobaltdb`.`vb`.`qty` desc limit 3,10",
		"v5":  "select `cobaltdb`.`va`.`id` AS `id`,`cobaltdb`.`va`.`name` AS `name`,`cobaltdb`.`va`.`amt` AS `amt` from `cobaltdb`.`va`",
		"v6":  "select `cobaltdb`.`va`.`id` AS `id`,count(distinct `cobaltdb`.`va`.`name`) AS `cn`,coalesce(`cobaltdb`.`va`.`amt`,0) AS `z`,(`cobaltdb`.`va`.`amt` is null) AS `isn`,(`cobaltdb`.`va`.`name` like 'a%') AS `l`,(`cobaltdb`.`va`.`id` between 1 and 5) AS `b` from `cobaltdb`.`va` group by `cobaltdb`.`va`.`id`,`cobaltdb`.`va`.`amt`,`cobaltdb`.`va`.`name`",
		"v7":  "select `cobaltdb`.`v1`.`id` AS `id`,`cobaltdb`.`v1`.`name` AS `name` from `cobaltdb`.`v1` where (`cobaltdb`.`v1`.`id` > 0)",
		"v8":  "select `x`.`id` AS `id`,`x`.`n` AS `n` from (select `cobaltdb`.`va`.`id` AS `id`,`cobaltdb`.`va`.`name` AS `n` from `cobaltdb`.`va` where (`cobaltdb`.`va`.`amt` > 1)) `x` where (`x`.`id` > 1)",
		"v9":  "select `cobaltdb`.`va`.`id` AS `id`,`cobaltdb`.`va`.`name` AS `name` from `cobaltdb`.`va` union all select `cobaltdb`.`vb`.`aid` AS `aid`,`cobaltdb`.`vb`.`qty` AS `qty` from `cobaltdb`.`vb`",
		"v10": "select `cobaltdb`.`va`.`id` AS `id`,row_number() OVER (PARTITION BY `cobaltdb`.`va`.`name` ORDER BY `cobaltdb`.`va`.`amt` desc,`cobaltdb`.`va`.`id` )  AS `rn`,(sum(`cobaltdb`.`va`.`amt`) OVER (ORDER BY `cobaltdb`.`va`.`id` ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)  + 1) AS `s`,rank() OVER ()  AS `r`,lag(`cobaltdb`.`va`.`amt`,1,0) OVER (ORDER BY `cobaltdb`.`va`.`id` RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)  AS `l` from `cobaltdb`.`va`",
	}
	for name, def := range want {
		if got := rowsToStr(t, db, ctx, "SELECT VIEW_DEFINITION FROM information_schema.VIEWS WHERE TABLE_NAME = '"+name+"'"); got != def {
			t.Errorf("%s VIEW_DEFINITION:\n got %s\nwant %s", name, got, def)
		}
	}
	for name, create := range map[string]string{
		"v2": "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`localhost` SQL SECURITY DEFINER VIEW `v2` AS select `a`.`id` AS `id`,`a`.`name` AS `name`,sum(`b`.`qty`) AS `total`,count(0) AS `n` from (`va` `a` join `vb` `b` on((`b`.`aid` = `a`.`id`))) group by `a`.`id`,`a`.`name` having (`total` > 1) order by `a`.`name` limit 5",
		"v4": "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`localhost` SQL SECURITY DEFINER VIEW `v4` AS select distinct `va`.`name` AS `name`,`vb`.`qty` AS `qty` from (`va` left join `vb` on((`vb`.`aid` = `va`.`id`))) where (`va`.`id` in (select `vb`.`aid` from `vb`) and exists(select 1 from `vb` `x` where (`x`.`qty` > `va`.`amt`)) is false) order by `vb`.`qty` desc limit 3,10",
	} {
		if got := rowsToStr(t, db, ctx, "SHOW CREATE VIEW "+name); got != name+"|"+create+"|utf8mb4|utf8mb4_0900_ai_ci" {
			t.Errorf("SHOW CREATE VIEW %s:\n got %s\nwant %s", name, got, create)
		}
	}
	// The canonical texts load back and give the same rows.
	for _, name := range []string{"v1", "v2", "v3", "v4", "v5", "v6", "v7"} {
		rows, err := db.Query(ctx, "SHOW CREATE VIEW "+name)
		if err != nil {
			t.Fatal(err)
		}
		var vn, create, cs, coll string
		rows.Next()
		if err := rows.Scan(&vn, &create, &cs, &coll); err != nil {
			t.Fatal(err)
		}
		rows.Close()
		copyName := name + "_copy"
		mustExec(t, db, ctx, strings.Replace(create, "VIEW `"+name+"`", "VIEW `"+copyName+"`", 1))
		if a, b := rowsToStr(t, db, ctx, "SELECT * FROM "+name+" ORDER BY 1, 2"), rowsToStr(t, db, ctx, "SELECT * FROM "+copyName+" ORDER BY 1, 2"); a != b {
			t.Errorf("%s reloaded: %s, want %s", name, b, a)
		}
	}
}
