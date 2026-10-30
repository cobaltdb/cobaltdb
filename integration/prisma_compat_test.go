package integration

import (
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Found with Prisma 5 (db push, db pull, migrate diff and the client)
// against the server:
//   - every write failed: Prisma qualifies tables with the database
//     (INSERT INTO `app`.`User`), and the COM_STMT_PREPARE check parses
//     with ParseStrict, which skipped the token preprocessing that drops
//     schema qualifiers;
//   - its index introspection sorts information_schema.statistics with
//     ORDER BY BINARY table_name, BINARY index_name, and expression ORDER
//     BY items over a derived table, view or information_schema were
//     skipped silently, so columns were attached to the wrong index;
//   - INTEGER columns (Prisma's Int) were reported as bigint and BOOLEAN
//     DEFAULT false as FALSE, so a second db push wanted to rebuild every
//     table.
func TestPrismaIntrospectionCompat(t *testing.T) {
	for _, sql := range []string{
		"INSERT INTO `app`.`User` (`id`,`email`) VALUES (?,?)",
		"SELECT `app`.`User`.`id` FROM `app`.`User` WHERE `app`.`User`.`email` = ?",
		"UPDATE `app`.`User` SET `email` = ? WHERE `app`.`User`.`id` = ?",
	} {
		if _, err := query.ParseStrict(sql); err != nil {
			t.Errorf("ParseStrict(%s): %v", sql, err)
		}
	}

	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE `User` (`id` INTEGER NOT NULL AUTO_INCREMENT, `email` VARCHAR(191) NOT NULL, `ok` BOOLEAN NOT NULL DEFAULT false, UNIQUE INDEX `User_email_key`(`email`), PRIMARY KEY (`id`))")
	mustExec(t, db, ctx, "CREATE TABLE `Post` (`id` INTEGER NOT NULL AUTO_INCREMENT, `authorId` INTEGER NOT NULL, `published` BOOLEAN NOT NULL DEFAULT true, INDEX `Post_authorId_published_idx`(`authorId`, `published`), PRIMARY KEY (`id`))")
	for q, want := range map[string]string{
		"SELECT table_name, index_name, column_name, seq_in_index FROM information_schema.statistics WHERE table_schema = DATABASE() ORDER BY BINARY table_name, BINARY index_name, seq_in_index": "Post|PRIMARY|id|1;Post|Post_authorId_published_idx|authorId|1;Post|Post_authorId_published_idx|published|2;User|PRIMARY|id|1;User|User_email_key|email|1",
		"SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, COLUMN_DEFAULT FROM information_schema.COLUMNS WHERE TABLE_NAME = 'User' ORDER BY ORDINAL_POSITION":                                          "id|int|int|NULL;email|varchar|varchar(191)|NULL;ok|tinyint|tinyint(1)|0",
		"SELECT t, q FROM (SELECT 'b' AS t, 1 AS q UNION ALL SELECT 'a', 2 UNION ALL SELECT 'C', 3) d ORDER BY UPPER(t)":                                                                          "a|2;b|1;C|3",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s\n got %q\nwant %q", q, got, want)
		}
	}
	if show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE `Post`"); !strings.Contains(show, "`published` tinyint(1) NOT NULL DEFAULT '1'") {
		t.Errorf("SHOW CREATE TABLE Post:\n%s", show)
	}
}
