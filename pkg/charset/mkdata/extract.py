#!/usr/bin/env python3
"""Extract MySQL's character set conversions from a running MySQL 8.4.

Usage: extract.py OUTDIR

Runs the mysql client in the docker container named by $MYSQL_CONTAINER
(default my84, root password $MYSQL_PASSWORD, default p) and writes, per
character set:

  OUTDIR/<cs>.enc  "<code point hex>\t<bytes hex>" for every BMP character
                   MySQL converts to <cs> (characters it turns into '?' are
                   left out);
  OUTDIR/<cs>.dec  "<bytes hex>\t<utf32 hex>" for every 1- and 2-byte
                   sequence (and ujis/eucjpms 3-byte 0x8F sequence) that
                   MySQL reads as one character other than '?';

and OUTDIR/collations.txt (id, name, character set, default) for the
collation ids a handshake can name. pack.go turns them into tables.bin and
collations.go. gb18030's 4-byte codes are the inverse of its .enc table,
and its supplementary characters follow GB 18030's linear formula.
"""
import os
import subprocess
import sys

CONTAINER = os.environ.get("MYSQL_CONTAINER", "my84")
PASSWORD = os.environ.get("MYSQL_PASSWORD", "p")
M = ["docker", "exec", "-i", CONTAINER, "mysql", "-uroot", "-p" + PASSWORD,
     "-N", "--batch", "--default-character-set=utf8mb4"]

SINGLE = ("armscii8 ascii cp1250 cp1251 cp1256 cp1257 cp850 cp852 cp866 dec8 "
          "geostd8 greek hebrew hp8 keybcs2 koi8r koi8u latin1 latin2 latin5 "
          "latin7 macce macroman swe7 tis620").split()
MULTI = "big5 cp932 euckr gb2312 gbk sjis ujis eucjpms gb18030".split()


def q(sql):
    r = subprocess.run(M, input=sql.encode(), capture_output=True)
    if r.returncode != 0:
        sys.exit(r.stderr.decode())
    return [l.split("\t") for l in r.stdout.decode().splitlines() if l]


def main():
    out = sys.argv[1]
    os.makedirs(out, exist_ok=True)
    q("CREATE DATABASE IF NOT EXISTS charset_extract;"
      "SET SESSION cte_max_recursion_depth = 70000;"
      "CREATE TABLE IF NOT EXISTS charset_extract.n (n INT PRIMARY KEY);"
      "INSERT IGNORE INTO charset_extract.n WITH RECURSIVE c(n) AS "
      "(SELECT 0 UNION ALL SELECT n + 1 FROM c WHERE n < 65535) SELECT n FROM c;")
    n = "charset_extract.n"
    for cs in SINGLE + MULTI:
        enc = q(f"SELECT HEX(n), HEX(CONVERT(CHAR(n USING utf32) USING {cs})) "
                f"FROM {n} WHERE n < 55296 OR n > 57343")
        with open(os.path.join(out, cs + ".enc"), "w") as f:
            for cp, h in enc:
                if h != "3F" or cp == "3F":
                    f.write(f"{cp}\t{h}\n")
        rows = q(f"SELECT LPAD(HEX(n), 2, '0'), HEX(CONVERT(CONVERT(UNHEX(LPAD(HEX(n), 2, '0')) "
                 f"USING {cs}) USING utf32)) FROM {n} WHERE n < 256")
        if cs in MULTI:
            rows += q(f"SELECT LPAD(HEX(n), 4, '0'), HEX(CONVERT(CONVERT(UNHEX(LPAD(HEX(n), 4, '0')) "
                      f"USING {cs}) USING utf32)) FROM {n} WHERE n >= 32768")
        if cs in ("ujis", "eucjpms"):
            rows += q(f"SELECT CONCAT('8F', LPAD(HEX(n), 4, '0')), HEX(CONVERT(CONVERT(UNHEX("
                      f"CONCAT('8F', LPAD(HEX(n), 4, '0'))) USING {cs}) USING utf32)) "
                      f"FROM {n} WHERE n >= 32896")
        with open(os.path.join(out, cs + ".dec"), "w") as f:
            for i, o in rows:
                if len(o) == 8 and (o != "0000003F" or i == "3F"):
                    f.write(f"{i}\t{o}\n")
        print(cs, len(enc), len(rows), flush=True)
    with open(os.path.join(out, "collations.txt"), "w") as f:
        for row in q("SELECT ID, COLLATION_NAME, CHARACTER_SET_NAME, IS_DEFAULT "
                     "FROM information_schema.COLLATIONS WHERE ID < 256 ORDER BY ID"):
            f.write("\t".join(row) + "\n")
    q("DROP DATABASE charset_extract")


if __name__ == "__main__":
    main()
