# SQL Reference

## Data Definition Language (DDL)

### CREATE TABLE

```sql
CREATE TABLE table_name (
    column_name datatype [constraints],
    ...
);
```

**Example:**
```sql
CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT,
    age INTEGER DEFAULT 18
);
```

**Supported Data Types:**
- `INTEGER` - 64-bit signed integer
- `TEXT` - UTF-8 string
- `REAL` - 64-bit floating point
- `BLOB` - Binary large object
- `BOOLEAN` - Boolean value
- `JSON` - JSON text
- `DATE` - Date value
- `TIMESTAMP` - Timestamp value
- `DATETIME` - Date and time value
- `VECTOR(n)` - Vector of n dimensions (for embeddings/AI)

MySQL's type names are accepted and enforced on write as well: `TINYINT` ...
`BIGINT` (with `UNSIGNED`), `DECIMAL(p,s)`, `FLOAT`/`DOUBLE`, `CHAR(n)`/`VARCHAR(n)`,
`TINYTEXT` ... `LONGTEXT`, `BINARY`/`VARBINARY`/`BLOB` types, `TIME`, `YEAR`, `BIT(n)`,
`ENUM`, `SET` and the spatial types. `INT` and `INTEGER` are 64-bit.

**Constraints:**
- `PRIMARY KEY` - Primary key. An `AUTO_INCREMENT` key left out or given NULL takes the next value; a plain `INTEGER` key does so only through the embedded API (MySQL protocol sessions refuse it as MySQL does)
- `NOT NULL` - Column cannot be NULL
- `UNIQUE`, `DEFAULT`, `CHECK`, `FOREIGN KEY ... REFERENCES` (with `ON DELETE` / `ON UPDATE` actions), `AUTO_INCREMENT`, generated columns (`AS (expr) [VIRTUAL | STORED]`)

### CREATE INDEX

```sql
CREATE INDEX index_name ON table_name(column_name);
```

**Example:**
```sql
CREATE INDEX idx_email ON users(email);
```

### DROP TABLE

```sql
DROP TABLE table_name;
```

**Example:**
```sql
DROP TABLE users;
```

## Data Manipulation Language (DML)

### INSERT

```sql
INSERT INTO table_name (columns...) VALUES (values...);
```

**Example:**
```sql
-- Single row
INSERT INTO users (name, email) VALUES ('John', 'john@example.com');

-- Multiple rows
INSERT INTO users (name, email) VALUES
    ('Alice', 'alice@example.com'),
    ('Bob', 'bob@example.com');

-- With placeholders
INSERT INTO users (name, email) VALUES (?, ?);
```

### SELECT

```sql
SELECT columns... FROM table_name [WHERE condition] [ORDER BY column];
```

**Example:**
```sql
-- All columns
SELECT * FROM users;

-- Specific columns
SELECT name, email FROM users;

-- With WHERE
SELECT * FROM users WHERE age > 18;

-- With multiple conditions
SELECT * FROM users WHERE age >= 18 AND email IS NOT NULL;

-- Ordered results
SELECT * FROM users ORDER BY name;
```

**Supported Operators:**
- `=` - Equal
- `!=` / `<>` - Not equal
- `<` - Less than
- `>` - Greater than
- `<=` - Less than or equal
- `>=` - Greater than or equal
- `IS NULL` - Is NULL
- `IS NOT NULL` - Is not NULL
- `AND` - Logical AND
- `OR` - Logical OR
- `IN`, `BETWEEN`, `LIKE`, `REGEXP`, `<=>`, `XOR`, `NOT`

### UPDATE

```sql
UPDATE table_name SET column = value [, ...] [WHERE condition];
```

**Example:**
```sql
-- Update single row
UPDATE users SET age = 25 WHERE name = 'John';

-- Update multiple rows
UPDATE users SET status = 'active' WHERE age >= 18;

-- With placeholders
UPDATE users SET age = ? WHERE id = ?;
```

### DELETE

```sql
DELETE FROM table_name [WHERE condition];
```

**Example:**
```sql
-- Delete specific row
DELETE FROM users WHERE id = 1;

-- Delete multiple rows
DELETE FROM users WHERE age < 18;

-- Delete all rows
DELETE FROM users;
```

## Transactions

```sql
BEGIN;
-- SQL statements
COMMIT;
```

Or with rollback:
```sql
BEGIN;
INSERT INTO users (name) VALUES ('Alice');
ROLLBACK;
```

`START TRANSACTION`, `SAVEPOINT`, `ROLLBACK TO SAVEPOINT` and `RELEASE SAVEPOINT`
are supported. Isolation is read committed: a re-read can see rows other
transactions committed meanwhile, except in a transaction started with
`START TRANSACTION WITH CONSISTENT SNAPSHOT`. Writes in an explicit transaction
lock their rows; `SELECT ... FOR UPDATE` and `FOR SHARE` (with `SKIP LOCKED` or
`NOWAIT`) lock the rows they read. A lock wait that closes a cycle fails with a
deadlock error (MySQL 1213) and a wait past the lock wait timeout (50 s by
default) with error 1205.

## Placeholders

Use `?` for parameterized queries:

```go
db.Exec(ctx, "INSERT INTO users (name, age) VALUES (?, ?)", "John", 30)
db.Query(ctx, "SELECT * FROM users WHERE age > ?", 18)
```

## JSON Support

CobaltDB supports JSON data type:

```sql
CREATE TABLE products (
    id INTEGER PRIMARY KEY,
    name TEXT,
    attributes JSON
);

INSERT INTO products (name, attributes) VALUES (
    'Laptop',
    '{"color": "silver", "ram": "16GB"}'
);
```

Query JSON data with MySQL's JSON functions and operators:

```sql
SELECT name, attributes->>'$.color' FROM products;
SELECT * FROM products WHERE JSON_EXTRACT(attributes, '$.ram') = '16GB';
```
