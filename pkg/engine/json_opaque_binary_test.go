package engine

import (
	"strings"
	"testing"
)

// MySQL 8.4 embeds a binary string in JSON as an opaque value written
// "base64:typeN:...", N the value's field type, and a geometry as its
// GeoJSON; columns of derived tables keep their binary type, and spatial
// measurements are DOUBLEs (ROUND half to even). Expected values are
// MySQL 8.4's.
func TestJSONOpaqueBinaryValues(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE jb (id INT PRIMARY KEY, b VARBINARY(4), f BINARY(3), bl BLOB, tb TINYBLOB, mb MEDIUMBLOB, lb LONGBLOB, bt BIT(8), g GEOMETRY, s VARCHAR(5))",
		"INSERT INTO jb VALUES (1, 'aB', 'aB', 'xy', 't', 'm', 'l', b'1000001', ST_GeomFromText('POINT(1 2)'), 'str')")
	for _, c := range []struct{ q, want string }{
		{"SELECT JSON_ARRAY(b, f, bl, tb, mb, lb, bt) FROM jb", `["base64:type15:YUI=", "base64:type254:YUIA", "base64:type252:eHk=", "base64:type249:dA==", "base64:type250:bQ==", "base64:type251:bA==", "base64:type16:QQ=="]`},
		{"SELECT JSON_ARRAY(LOWER(bl), IF(1, f, f), COALESCE(f), IF(1, tb, tb), IF(1, f, b), IF(1, s, b), CAST(b AS BINARY(3))) FROM jb", `["base64:type15:eHk=", "base64:type254:YUIA", "base64:type254:YUIA", "base64:type252:dA==", "base64:type15:YUIA", "base64:type15:c3Ry", "base64:type15:YUIA"]`},
		{"SELECT JSON_ARRAY(0x41, UNHEX('FF00'), CAST('' AS BINARY), s, MD5('a')) FROM jb", `["base64:type15:QQ==", "base64:type15:/wA=", "base64:type15:", "str", "0cc175b9c0f1b6a831c399e269772661"]`},
		{"SELECT CAST(b AS JSON), JSON_SET('{}', '$.a', b), JSON_UNQUOTE(JSON_EXTRACT(JSON_ARRAY(b), '$[0]')) FROM jb", `"base64:type15:YUI=",{"a": "base64:type15:YUI="},base64:type15:YUI=`},
		{"SELECT JSON_ARRAY(x, y), JSON_ARRAY((SELECT tb FROM jb)) FROM (SELECT f x, bl y FROM jb) t", `["base64:type254:YUIA", "base64:type252:eHk="],["base64:type252:dA=="]`},
		{"SELECT JSON_ARRAYAGG(b), JSON_OBJECTAGG('k', bl) FROM jb", `["base64:type15:YUI="],{"k": "base64:type252:eHk="}`},
		{"SELECT JSON_ARRAY(g), JSON_OBJECT('a', POINT(1, 2.5)), CAST(ST_GeomFromText('LINESTRING(0 0,1.5 2)') AS JSON) FROM jb", `[{"type": "Point", "coordinates": [1.0, 2.0]}],{"a": {"type": "Point", "coordinates": [1.0, 2.5]}},{"type": "LineString", "coordinates": [[0.0, 0.0], [1.5, 2.0]]}`},
		{"SELECT JSON_ARRAY(ST_X(POINT(1, 2)), ST_AsBinary(POINT(1, 2)))", `[1.0, "base64:type251:AQEAAAAAAAAAAADwPwAAAAAAAABA"]`},
		{"SELECT ROUND(ST_X(POINT(2.5, 2))), ROUND(ST_Distance(POINT(0, 0), POINT(0, 2.5))), ROUND(ST_Y(POINT(1, 0.5))), ST_AsText(ST_X(POINT(1, 2), 5))", "2,2,0,POINT(5 2)"},
		{"SELECT HEX(f | f), HEX(~f), BIT_COUNT(f), HEX(BIT_OR(f)) FROM (SELECT f FROM jb) t", "614200,9EBDFF,5,614200"},
		{"SELECT HEX(BIT_XOR(x)) FROM (SELECT 0x0102 x UNION ALL SELECT 0x1020) t", "1122"},
		{`SELECT 0x41 MEMBER OF ('["A"]'), CAST(0x41 AS JSON) MEMBER OF (JSON_ARRAY(0x41)), CAST('[1]' AS JSON) MEMBER OF ('[[1]]'), '[1]' MEMBER OF ('[[1]]')`, "0,1,1,0"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.q, got, c.want)
		}
	}
}

// JSON_OBJECTAGG of a NULL key is 3158 and of a binary key 3144, and
// JSON_OBJECT of a binary key 3144, as in MySQL 8.4 (the rows were
// skipped and the keys read as text).
func TestJSONObjectKeysRefused(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE joa (id INT PRIMARY KEY, g INT, k VARCHAR(5), b VARBINARY(3), v INT)",
		"INSERT INTO joa VALUES (1, 1, 'a', 'x', 10), (2, 1, NULL, 'y', 20), (3, 2, 'c', 'z', 30)")
	if got := queryRowsText(t, db, ctx, "SELECT g, JSON_OBJECTAGG(k, v) FROM joa WHERE id <> 2 GROUP BY g ORDER BY g"); got != `1,{"a": 10} 2,{"c": 30}` {
		t.Errorf("got %s", got)
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT JSON_OBJECTAGG(k, v) FROM joa", "NULL member names"},
		{"SELECT g, JSON_OBJECTAGG(k, v) FROM joa GROUP BY g", "NULL member names"},
		{"SELECT JSON_OBJECTAGG(b, v) FROM joa", "CHARACTER SET 'binary'"},
		{"SELECT JSON_OBJECT(b, 1) FROM joa", "CHARACTER SET 'binary'"},
	} {
		rows, err := db.Query(ctx, c.q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: error %v, want %q", c.q, err, c.want)
		}
	}
}
