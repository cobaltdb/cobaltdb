package main

import "testing"

// [mysql] transaction_isolation is the server's isolation level, checked
// when the file loads (mysqld's names, hyphens or spaces).
func TestConfigTransactionIsolation(t *testing.T) {
	cv, err := loadConfigFile(writeConfig(t, "[mysql]\ntransaction_isolation = \"REPEATABLE-READ\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cv.TransactionIsolation == nil || *cv.TransactionIsolation != "REPEATABLE-READ" {
		t.Fatalf("TransactionIsolation = %v", cv.TransactionIsolation)
	}
	if _, err := loadConfigFile(writeConfig(t, "[mysql]\ntransaction_isolation = snapshot\n")); err == nil {
		t.Fatal("an unknown isolation level was accepted")
	}
}
