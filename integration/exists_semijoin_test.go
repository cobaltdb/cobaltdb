package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A correlated EXISTS whose correlation is one equality of numeric
// columns runs as a semi-join: the rest of the subquery once per
// statement, then a lookup per outer row (catalog_exists_semijoin.go). It
// used to run the whole subquery per outer row (Snipe-IT's RTD asset
// scope, 7x slower than MySQL). These shapes, decorrelated or not, must
// keep MySQL 8.4's results (NULL keys, NOT EXISTS, aggregates, nested
// subqueries, joins, value sets past 32 rows).
func TestCorrelatedExistsSemiJoin(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE s (id INT PRIMARY KEY, k INT, flag INT, name VARCHAR(10))",
		"CREATE TABLE t (id INT PRIMARY KEY, sid INT, d DOUBLE, txt VARCHAR(10))",
		"INSERT INTO s VALUES (1,10,1,'a'),(2,20,0,'b'),(3,NULL,1,'c'),(4,10,1,'d'),(5,2,1,'e')",
		"INSERT INTO t VALUES (1,1,1.0,'x'),(2,2,2.0,'y'),(3,NULL,3.0,'z'),(4,5,4.5,'w'),(5,9,2.0,'v'),(6,3,10,'u')",
		"CREATE TABLE big (id INT PRIMARY KEY, v INT)",
		"INSERT INTO big VALUES (1,1),(2,2),(3,3),(4,4),(5,5),(6,6),(7,0),(8,1),(9,2),(10,3),(11,4),(12,5),(13,6),(14,0),(15,1),(16,2),(17,3),(18,4),(19,5),(20,6),(21,0),(22,1),(23,2),(24,3),(25,4),(26,5),(27,6),(28,0),(29,1),(30,2),(31,3),(32,4),(33,5),(34,6),(35,0),(36,1),(37,2),(38,3),(39,4),(40,5),(41,6),(42,0),(43,1),(44,2),(45,3),(46,4),(47,5),(48,6),(49,0),(50,1),(51,2),(52,3),(53,4),(54,5),(55,6),(56,0),(57,1),(58,2),(59,3),(60,4),(61,5),(62,6),(63,0),(64,1),(65,2),(66,3),(67,4),(68,5),(69,6),(70,0),(71,1),(72,2),(73,3),(74,4),(75,5),(76,6),(77,0),(78,1),(79,2),(80,3),(81,4),(82,5),(83,6),(84,0),(85,1),(86,2),(87,3),(88,4),(89,5),(90,6),(91,0),(92,1),(93,2),(94,3),(95,4),(96,5),(97,6),(98,0),(99,1),(100,2),(101,3),(102,4),(103,5),(104,6),(105,0),(106,1),(107,2),(108,3),(109,4),(110,5),(111,6),(112,0),(113,1),(114,2),(115,3),(116,4),(117,5),(118,6),(119,0),(120,1),(121,2),(122,3),(123,4),(124,5),(125,6),(126,0),(127,1),(128,2),(129,3),(130,4),(131,5),(132,6),(133,0),(134,1),(135,2),(136,3),(137,4),(138,5),(139,6),(140,0),(141,1),(142,2),(143,3),(144,4),(145,5),(146,6),(147,0),(148,1),(149,2),(150,3),(151,4),(152,5),(153,6),(154,0),(155,1),(156,2),(157,3),(158,4),(159,5),(160,6),(161,0),(162,1),(163,2),(164,3),(165,4),(166,5),(167,6),(168,0),(169,1),(170,2),(171,3),(172,4),(173,5),(174,6),(175,0),(176,1),(177,2),(178,3),(179,4),(180,5),(181,6),(182,0),(183,1),(184,2),(185,3),(186,4),(187,5),(188,6),(189,0),(190,1),(191,2),(192,3),(193,4),(194,5),(195,6),(196,0),(197,1),(198,2),(199,3),(200,4)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT id FROM t WHERE EXISTS (SELECT * FROM s WHERE s.id = t.sid AND s.flag = 1) ORDER BY id", "1;4;6"},
		{"SELECT id FROM t WHERE NOT EXISTS (SELECT * FROM s WHERE s.id = t.sid AND s.flag = 1) ORDER BY id", "2;3;5"},
		{"SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM s WHERE t.sid = s.k) ORDER BY id", "1;3;4;5;6"},
		{"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.k = t.d * 5) ORDER BY id", "2;5"},
		{"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s x WHERE x.id = t.d) ORDER BY id", "1;2;3;5"},
		{"SELECT id, IF(EXISTS (SELECT 1 FROM s WHERE s.id = t.sid), 1, 0) AS e FROM t ORDER BY id", "1|1;2|1;3|0;4|1;5|0;6|1"},
		{"SELECT id FROM t WHERE EXISTS (SELECT COUNT(*) FROM s WHERE s.id = t.sid AND s.flag = 7) ORDER BY id", "1;2;3;4;5;6"},
		{"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.id = t.sid AND s.id IN (SELECT id FROM s WHERE flag = 1)) ORDER BY id", "1;4;6"},
		{"SELECT t.id FROM t JOIN s ON s.id = t.id WHERE EXISTS (SELECT 1 FROM s s2 WHERE s2.id = t.sid AND s2.name <> s.name) ORDER BY t.id", "4"},
		{"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.id = t.sid AND s.k = t.id * 10) ORDER BY id", "1;2"},
		{"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t t2 WHERE t2.sid = t.id) ORDER BY id", "1;2;3;5"},
		{"SELECT id FROM t WHERE EXISTS (SELECT 1 FROM big WHERE big.id = t.sid * 40 AND big.v > 0) ORDER BY id", "1;2;4;6"},
		{"SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM big WHERE big.v = t.sid AND big.id > 100) ORDER BY id", "3;5"},
	} {
		if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
			t.Errorf("%s:\n got %s\nwant %s", tc.q, got, tc.want)
		}
	}
}
