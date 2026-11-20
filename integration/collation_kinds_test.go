package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCollationKindsFoldLikeMySQL pins the per-collation rules measured on
// MySQL 8.4. Every _ci collation used to fold alike ('ı' as 'i', 'ß' kept),
// so utf8mb4_0900_ai_ci matched 'ılık' to 'ilik', the Turkish collations
// matched 'çiçek' to 'cicek' and 'Işık' to 'isik', and 'ß' never equaled
// 'ss'.
func TestCollationKindsFoldLikeMySQL(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, `CREATE TABLE ck (id INT PRIMARY KEY,
		g VARCHAR(20) COLLATE utf8mb4_general_ci,
		u VARCHAR(20) COLLATE utf8mb4_unicode_ci,
		a VARCHAR(20) COLLATE utf8mb4_0900_ai_ci,
		tr VARCHAR(20) COLLATE utf8mb4_tr_0900_ai_ci,
		tk VARCHAR(20) COLLATE utf8mb4_turkish_ci,
		KEY ka (a), KEY ktr (tr), KEY kg (g))`)
	for _, r := range []struct{ id, s string }{
		{"1", "ılık"}, {"2", "ilik"}, {"3", "Işık"}, {"4", "İzmir"}, {"5", "çiçek"}, {"6", "cz"},
		{"7", "Straße"}, {"8", "strasse"}, {"9", "jale"}, {"10", "hz"}, {"11", "Øre"}, {"12", "ore"}, {"13", "stras"},
	} {
		v := "'" + r.s + "'"
		mustExec(t, db, ctx, "INSERT INTO ck VALUES ("+r.id+","+v+","+v+","+v+","+v+","+v+")")
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT id FROM ck WHERE g = 'ilik' ORDER BY id", "1;2"},
		{"SELECT id FROM ck WHERE u = 'ilik' ORDER BY id", "2"},
		{"SELECT id FROM ck WHERE a = 'ilik' ORDER BY id", "2"},
		{"SELECT id FROM ck WHERE tr = 'ılık' ORDER BY id", "1"},
		{"SELECT id FROM ck WHERE tk = 'ılık' ORDER BY id", "1"},
		{"SELECT id FROM ck WHERE tr = 'ışık' ORDER BY id", "3"},
		{"SELECT id FROM ck WHERE a = 'isik' ORDER BY id", ""},
		{"SELECT id FROM ck WHERE tr = 'izmir' ORDER BY id", "4"},
		{"SELECT id FROM ck WHERE tr = 'cicek' ORDER BY id", ""},
		{"SELECT id FROM ck WHERE a = 'cicek' ORDER BY id", "5"},
		{"SELECT id FROM ck WHERE a = 'strasse' ORDER BY id", "7;8"},
		{"SELECT id FROM ck WHERE g = 'stras' ORDER BY id", "13"},
		{"SELECT id FROM ck WHERE g = 'strase' ORDER BY id", "7"},
		{"SELECT id FROM ck WHERE a = 'ore' ORDER BY id", "11;12"},
		{"SELECT id FROM ck WHERE g = 'ore' ORDER BY id", "12"},
		{"SELECT GROUP_CONCAT(a ORDER BY a, id) FROM ck", "çiçek,cz,hz,ilik,Işık,İzmir,ılık,jale,Øre,ore,stras,Straße,strasse"},
		{"SELECT GROUP_CONCAT(tr ORDER BY tr, id) FROM ck", "cz,çiçek,hz,ılık,Işık,ilik,İzmir,jale,Øre,ore,stras,Straße,strasse"},
		{"SELECT GROUP_CONCAT(u ORDER BY u, id) FROM ck", "çiçek,cz,hz,ilik,Işık,İzmir,ılık,jale,ore,Øre,stras,Straße,strasse"},
		{"SELECT GROUP_CONCAT(g ORDER BY g, id) FROM ck", "çiçek,cz,hz,ılık,ilik,Işık,İzmir,jale,ore,stras,Straße,strasse,Øre"},
		{"SELECT id FROM ck WHERE a LIKE 'i%' ORDER BY id", "2;3;4"},
		{"SELECT id FROM ck WHERE tr LIKE '_şık' ORDER BY id", "3"},
		{"SELECT id FROM ck WHERE a LIKE 'stra_e' ORDER BY id", "7"},
		{"SELECT id FROM ck WHERE a > 'i' AND a < 'j' ORDER BY id", "1;2;3;4"},
		{"SELECT id FROM ck WHERE tr >= 'h' AND tr < 'i' ORDER BY id", "1;3;10"},
		{"SELECT COUNT(DISTINCT g), COUNT(DISTINCT u), COUNT(DISTINCT a), COUNT(DISTINCT tr), COUNT(DISTINCT tk) FROM ck", "12|12|11|11|12"},
		{"SELECT x.id, y.id FROM ck x JOIN ck y ON x.tr = y.tr AND x.id < y.id ORDER BY 1, 2", "7|8;11|12"},
		{"SELECT 'ı' = 'i' COLLATE utf8mb4_general_ci, 'ı' = 'I' COLLATE utf8mb4_tr_0900_ai_ci, 'ç' = 'c' COLLATE utf8mb4_turkish_ci", "true|true|false"},
		{"SELECT MAX(a), MIN(a) FROM ck", "strasse|çiçek"},
		{"SELECT UPPER(tr), LOWER(tr) FROM ck WHERE id = 3", "IŞIK|işık"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE cku (s VARCHAR(10) COLLATE utf8mb4_0900_ai_ci UNIQUE)")
	mustExec(t, db, ctx, "INSERT INTO cku VALUES ('ılık'), ('ilik'), ('ß')")
	if _, err := db.Exec(ctx, "INSERT INTO cku VALUES ('ss')"); err == nil {
		t.Error("UNIQUE under utf8mb4_0900_ai_ci accepted 'ss' next to 'ß'")
	}
	if _, err := db.Exec(ctx, "INSERT INTO cku VALUES ('ILIK')"); err == nil {
		t.Error("UNIQUE under utf8mb4_0900_ai_ci accepted 'ILIK' next to 'ilik'")
	}
}

// TestPadSpaceCollations pins MySQL's PAD SPACE collations (general_ci,
// unicode_ci, unicode_520_ci, turkish_ci): trailing spaces do not count in
// comparisons, grouping and UNIQUE ('a' = 'a '), while the 0900
// collations and LIKE count them. Every collation compared NO PAD.
func TestPadSpaceCollations(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, `CREATE TABLE pad (id INT PRIMARY KEY, g VARCHAR(10) COLLATE utf8mb4_general_ci,
		u VARCHAR(10) COLLATE utf8mb4_unicode_ci, a VARCHAR(10) COLLATE utf8mb4_0900_ai_ci,
		f VARCHAR(10) COLLATE utf8mb4_unicode_520_ci, KEY kg (g), KEY ka (a))`)
	mustExec(t, db, ctx, "INSERT INTO pad VALUES (1,'a','a','a','a'),(2,'a ','a ','a ','a '),(3,'A  ','A  ','A  ','A  '),(4,'b','b','b','b'),(5,' a',' a',' a',' a')")
	for _, c := range []struct{ q, want string }{
		{"SELECT id FROM pad WHERE g = 'a' ORDER BY id", "1;2;3"},
		{"SELECT id FROM pad WHERE u = 'a ' ORDER BY id", "1;2;3"},
		{"SELECT id FROM pad WHERE a = 'a' ORDER BY id", "1"},
		{"SELECT id FROM pad WHERE f = 'A' ORDER BY id", "1;2;3"},
		{"SELECT id FROM pad WHERE g LIKE 'a' ORDER BY id", "1"},
		{"SELECT id FROM pad WHERE g IN ('a', 'x') ORDER BY id", "1;2;3"},
		{"SELECT COUNT(DISTINCT g), COUNT(DISTINCT u), COUNT(DISTINCT a), COUNT(DISTINCT f) FROM pad", "3|3|5|3"},
		{"SELECT CONCAT('[', g, ']'), COUNT(*) FROM pad GROUP BY g ORDER BY g", "[ a]|1;[a]|3;[b]|1"},
		{"SELECT x.id, y.id FROM pad x JOIN pad y ON x.g = y.g AND x.id < y.id ORDER BY 1, 2", "1|2;1|3;2|3"},
		{"SELECT id FROM pad WHERE g > 'a' ORDER BY id", "4"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE padu (s VARCHAR(10) COLLATE utf8mb4_general_ci UNIQUE)")
	mustExec(t, db, ctx, "INSERT INTO padu VALUES ('x')")
	if _, err := db.Exec(ctx, "INSERT INTO padu VALUES ('X  ')"); err == nil {
		t.Error("UNIQUE under utf8mb4_general_ci accepted 'X  ' next to 'x'")
	}
}
