#!/usr/bin/env python3
"""Extract the primary UCA weights of MySQL's case-insensitive collations
for punctuation, symbols, spaces and control characters from a running
MySQL 8.4.

Usage: extract.py OUTDIR

Runs the mysql client in the docker container named by $MYSQL_CONTAINER
(default my84, root password $MYSQL_PASSWORD, default p) and writes, per
collation (utf8mb4_unicode_ci, utf8mb4_unicode_520_ci,
utf8mb4_0900_ai_ci, utf8mb4_0900_as_ci), OUTDIR/<collation>.txt:
"<code point>\t<hex weights>" for every character of categories P, S, Z,
N, Cc and Cf up to U+1FFFF and the ASCII letters (WEIGHT_STRING: an empty
weight is an ignorable character; 0900_as_ci's has the secondary weights
after 0000). pack.go turns them into ../uca_punct.bin.
"""
import os
import subprocess
import sys
import unicodedata

CONTAINER = os.environ.get("MYSQL_CONTAINER", "my84")
PASSWORD = os.environ.get("MYSQL_PASSWORD", "p")
M = ["docker", "exec", "-i", CONTAINER, "mysql", "-uroot", "-p" + PASSWORD,
     "-N", "--batch", "--default-character-set=utf8mb4"]
COLLATIONS = ["utf8mb4_unicode_ci", "utf8mb4_unicode_520_ci", "utf8mb4_0900_ai_ci",
              "utf8mb4_0900_as_ci"]


def q(sql):
    r = subprocess.run(M, input=sql.encode(), capture_output=True)
    if r.returncode != 0:
        sys.exit(r.stderr.decode())
    return r.stdout.decode()


def main():
    out = sys.argv[1]
    os.makedirs(out, exist_ok=True)
    cps = []
    for cp in range(1, 0x20000):
        if 0xD800 <= cp <= 0xDFFF:
            continue
        c = chr(cp)
        cat = unicodedata.category(c)
        if cat[0] in "PSZN" or cat in ("Cc", "Cf") or c.isascii() and c.isalnum():
            cps.append(cp)
    sql = ["CREATE DATABASE IF NOT EXISTS mkuca; USE mkuca;",
           "DROP TABLE IF EXISTS uw;",
           "CREATE TABLE uw (cp INT PRIMARY KEY, c VARCHAR(2) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin);"]
    for i in range(0, len(cps), 1000):
        sql.append("INSERT INTO uw VALUES " + ",".join(
            "(%d,CONVERT(CHAR(%d USING utf32) USING utf8mb4))" % (cp, cp) for cp in cps[i:i + 1000]) + ";")
    q("\n".join(sql))
    for coll in COLLATIONS:
        rows = q("USE mkuca; SELECT cp, HEX(WEIGHT_STRING(c COLLATE %s)) FROM uw ORDER BY cp;" % coll)
        with open(os.path.join(out, coll + ".txt"), "w") as f:
            f.write(rows)
    q("DROP DATABASE mkuca;")


if __name__ == "__main__":
    main()
