package query

import "testing"

func TestStripExecutableComments(t *testing.T) {
	for in, want := range map[string]string{
		"CREATE VIEW v AS SELECT 1": "CREATE VIEW v AS SELECT 1",
		"/*!50003 CREATE TRIGGER t BEFORE INSERT ON x FOR EACH ROW SET NEW.a = '*/' */":                                                         "CREATE TRIGGER t BEFORE INSERT ON x FOR EACH ROW SET NEW.a = '*/'",
		"/*!50001 CREATE ALGORITHM=UNDEFINED */\n/*!50013 DEFINER=`root`@`localhost` SQL SECURITY DEFINER */\n/*!50001 VIEW `v` AS select 1 */": "CREATE ALGORITHM=UNDEFINED \n DEFINER=`root`@`localhost` SQL SECURITY DEFINER \n VIEW `v` AS select 1",
		"SELECT '/*!50003 x */'": "SELECT '/*!50003 x */'",
	} {
		if got := StripExecutableComments(in); got != want {
			t.Errorf("StripExecutableComments(%q) = %q, want %q", in, got, want)
		}
	}
}

// A character set introducer before a string or hex literal is dropped;
// an identifier that merely starts with _ is not.
func TestCharsetIntroducers(t *testing.T) {
	stmt, err := Parse("SELECT _latin1'@', _binary 'ab', _utf8mb4 0x41, _x FROM _t")
	if err != nil {
		t.Fatal(err)
	}
	cols := stmt.(*SelectStmt).Columns
	if s, ok := cols[0].(*StringLiteral); !ok || s.Value != "@" {
		t.Errorf("_latin1'@' = %#v", cols[0])
	}
	if s, ok := cols[1].(*StringLiteral); !ok || s.Value != "ab" {
		t.Errorf("_binary 'ab' = %#v", cols[1])
	}
	if id, ok := cols[3].(*Identifier); !ok || id.Name != "_x" {
		t.Errorf("_x = %#v", cols[3])
	}
}
