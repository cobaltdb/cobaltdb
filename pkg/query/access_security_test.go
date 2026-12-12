package query

import "testing"

func TestRequiredTableAccessLoadDataAndPrepareSecurity(t *testing.T) {
	// 1. Server-side LOAD DATA INFILE (non-LOCAL) must be adminOnly (FILE privilege).
	serverLoad, err := Parse("LOAD DATA INFILE '/data/import.csv' INTO TABLE items")
	if err != nil {
		t.Fatalf("parse server LOAD DATA: %v", err)
	}
	checks, adminOnly, _ := RequiredTableAccess(serverLoad)
	if !adminOnly {
		t.Fatal("non-LOCAL LOAD DATA INFILE must require admin (FILE privilege)")
	}
	if len(checks) != 1 || checks[0].Table != "items" || checks[0].Action != "INSERT" {
		t.Fatalf("unexpected checks for LOAD DATA INFILE: %+v", checks)
	}

	// 2. Client-side LOAD DATA LOCAL INFILE requires INSERT (and DELETE if REPLACE), NOT admin.
	localLoad, err := Parse("LOAD DATA LOCAL INFILE 'client.csv' REPLACE INTO TABLE items")
	if err != nil {
		t.Fatalf("parse LOCAL LOAD DATA: %v", err)
	}
	checks, adminOnly, _ = RequiredTableAccess(localLoad)
	if adminOnly {
		t.Fatal("LOAD DATA LOCAL INFILE should not require admin")
	}
	if len(checks) != 2 {
		t.Fatalf("expected INSERT+DELETE checks for REPLACE LOCAL INFILE, got %+v", checks)
	}

	// 3. PREPARE name FROM 'SELECT ... FROM secrets' must require SELECT on secrets
	// (preventing schema-probing of unauthorized tables).
	prepLit, err := Parse("PREPARE p1 FROM 'SELECT secret_col FROM secrets'")
	if err != nil {
		t.Fatalf("parse PREPARE literal: %v", err)
	}
	checks, adminOnly, tableless := RequiredTableAccess(prepLit)
	if adminOnly || tableless {
		t.Fatalf("PREPARE literal SELECT got adminOnly=%v tableless=%v, want table check on secrets", adminOnly, tableless)
	}
	if len(checks) != 1 || checks[0].Table != "secrets" || checks[0].Action != "SELECT" {
		t.Fatalf("PREPARE literal checks = %+v, want SELECT on secrets", checks)
	}

	// 4. PREPARE name FROM @var (dynamic SQL) must require admin (matching EXECUTE).
	prepVar, err := Parse("PREPARE p2 FROM @dyn_sql")
	if err != nil {
		t.Fatalf("parse PREPARE @var: %v", err)
	}
	_, adminOnly, _ = RequiredTableAccess(prepVar)
	if !adminOnly {
		t.Fatal("PREPARE FROM @var must require admin")
	}
}
