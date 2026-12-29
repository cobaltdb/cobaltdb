package engine

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// SetServerSQLMode sets the server's sql_mode (@@GLOBAL.sql_mode), the one
// MySQL protocol sessions start with and SET sql_mode = DEFAULT restores:
// MySQL 8.4's default unless set, which refuses zero dates (NO_ZERO_DATE,
// NO_ZERO_IN_DATE) in strict mode. An unknown mode name is an error.
// It applies to sessions created afterwards; call it before serving.
func SetServerSQLMode(mode string) error {
	normalized, err := normalizeSQLMode(mode)
	if err != nil {
		return err
	}
	if strings.EqualFold(normalized, "DEFAULT") {
		normalized = catalog.DefaultSQLMode
	}
	catalog.SetServerSQLMode(normalized)
	return nil
}

// ValidateSQLMode reports whether SetServerSQLMode accepts mode,
// without setting it (configuration validation).
func ValidateSQLMode(mode string) error {
	_, err := normalizeSQLMode(mode)
	return err
}

// SetServerTransactionIsolation sets the server's transaction isolation
// level (@@GLOBAL.transaction_isolation, mysqld's --transaction-isolation),
// the one MySQL protocol sessions start with: REPEATABLE-READ unless set.
// A REPEATABLE-READ or SERIALIZABLE session reads one view per transaction
// (read_view.go). It applies to sessions created afterwards; call it
// before serving.
func SetServerTransactionIsolation(level string) error {
	norm, ok := normalizeIsolationLevel(level)
	if !ok {
		return fmt.Errorf("unknown transaction isolation level %q (READ-UNCOMMITTED, READ-COMMITTED, REPEATABLE-READ or SERIALIZABLE)", level)
	}
	catalog.SetServerTransactionIsolation(norm)
	return nil
}

// ValidateTransactionIsolation reports whether SetServerTransactionIsolation
// accepts level, without setting it (configuration validation).
func ValidateTransactionIsolation(level string) error {
	if _, ok := normalizeIsolationLevel(level); !ok {
		return fmt.Errorf("unknown transaction isolation level %q (READ-UNCOMMITTED, READ-COMMITTED, REPEATABLE-READ or SERIALIZABLE)", level)
	}
	return nil
}
