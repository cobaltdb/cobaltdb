package query

import "testing"

// TestSplitStatementsBareCompoundBodies pins that a routine body that is one
// compound statement without BEGIN stays one statement (mysql clients send
// such bodies with DELIMITER), while the IF() function and statements
// around it still split.
func TestSplitStatementsBareCompoundBodies(t *testing.T) {
	cases := []struct {
		sql  string
		want int
	}{
		{"create procedure a0(x int) while x do set x = x-1; insert into t1 values ('a0', x); end while; select 1;", 2},
		{"create procedure b(x int) repeat insert into t1 values (x); set x = x-1; until x = 0 end repeat; select 1;", 2},
		{"create procedure c(x int) hmm: while x > 0 do insert into t1 values (x); set x = x-1; iterate hmm; end while hmm; select 1;", 2},
		{"create procedure e(x int) foo: loop if x = 0 then leave foo; end if; set x = x-1; end loop foo; select 1;", 2},
		{"create procedure f(x int) if x < 0 then insert into t1 values (0); elseif x = 0 then if x then select 1; end if; else select 2; end if; select 3;", 2},
		{"create procedure g(x int) case when x < 0 then select 0; when x = 0 then select 1; else select 2; end case; select 3;", 2},
		{"create trigger tr before insert on t for each row if new.a < 0 then set new.a = 0; end if; insert into t values (1);", 2},
		{"create function f(a int) returns int deterministic return if(a > 0, a, 0); select f(1);", 2},
		{"create table t (a int); insert into t values (if(1, 2, 3)); select 1;", 3},
		{"create procedure p() begin if 1 then select 1; end if; end; select 2;", 2},
	}
	for _, tc := range cases {
		if got := SplitStatements(tc.sql); len(got) != tc.want {
			t.Errorf("%s\n   got %d statements: %q", tc.sql, len(got), got)
		}
	}
}
