package catalog

import "testing"

// TestJSONSyntaxErrorMatchesMySQL pins RapidJSON's reasons and offsets as
// MySQL 8.4 reports them for CAST(text AS JSON).
func TestJSONSyntaxErrorMatchesMySQL(t *testing.T) {
	for _, c := range []struct {
		text, reason string
		pos          int
	}{
		{"x", jsonErrValueInvalid, 0},
		{"-x", jsonErrValueInvalid, 1},
		{"", jsonErrDocumentEmpty, 0},
		{"  ", jsonErrDocumentEmpty, 2},
		{"nul", jsonErrValueInvalid, 3},
		{"tru", jsonErrValueInvalid, 3},
		{"[1,", jsonErrValueInvalid, 3},
		{"[1 2]", jsonErrArrayMissComma, 3},
		{`{"a" 1}`, jsonErrObjectMissColon, 5},
		{"{a:1}", jsonErrObjectMissName, 1},
		{`{"a":1 "b"}`, jsonErrObjectMissComma, 7},
		{`"abc`, jsonErrMissQuotationMark, 4},
		{`"a\qb"`, jsonErrEscapeInvalid, 2},
		{`"\u12G4"`, jsonErrUnicodeEscapeHex, 1},
		{`"\uD800x"`, jsonErrSurrogateInvalid, 1},
		{"1.", jsonErrNumberMissFraction, 2},
		{"1e", jsonErrNumberMissExponent, 2},
		{"1e400", jsonErrNumberTooBig, 0},
		{"9e308", jsonErrNumberTooBig, 0},
		{"1.5e308x", jsonErrRootNotSingular, 7},
		{"1 2", jsonErrRootNotSingular, 2},
		{"01", jsonErrRootNotSingular, 1},
		{"[1,]", jsonErrValueInvalid, 3},
		{`{"a":1,}`, jsonErrObjectMissName, 7},
		{"-", jsonErrValueInvalid, 1},
		{"\"a\tb\"", jsonErrInvalidEncoding, 2},
		{"[[[", jsonErrValueInvalid, 3},
		{`{"a":[1,{"b":nul}]}`, jsonErrValueInvalid, 16},
		{"0x10", jsonErrRootNotSingular, 1},
		{"1.e5", jsonErrNumberMissFraction, 2},
		{".5", jsonErrValueInvalid, 0},
		{"+1", jsonErrValueInvalid, 0},
		{"NaN", jsonErrValueInvalid, 0},
		{"Infinity", jsonErrValueInvalid, 0},
		{"\"a\xffb\"", jsonErrInvalidEncoding, 2},
	} {
		reason, pos, bad := jsonSyntaxError(c.text)
		if !bad || reason != c.reason || pos != c.pos {
			t.Errorf("%q: got %q at %d (%v), want %q at %d", c.text, reason, pos, bad, c.reason, c.pos)
		}
	}
	for _, ok := range []string{"-0", "0", "1.5e308", "1e-400", `{"a":[1,{"b":null}],"c":"é😀"}`, " [ ] ", `"\/"`} {
		if reason, pos, bad := jsonSyntaxError(ok); bad {
			t.Errorf("%q refused: %q at %d", ok, reason, pos)
		}
	}
}
