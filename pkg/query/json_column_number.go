package query

// JSONColumnNumberEvaluator reads the value v of a JSON column e as a
// number the way MySQL's Item_field::val_real does for a JSON field
// (the catalog's EvalContext): numbers as they are, true/false 1/0, a
// string by its number, and null, arrays, objects and other strings 0
// (or the string's leading number) with warning 3156 "Invalid JSON value
// for CAST to <target> from column c at row n". ok is false when e is no
// JSON column.
type JSONColumnNumberEvaluator interface {
	JSONColumnNumber(e Expression, v interface{}, target string) (interface{}, bool)
}

// jsonColumnNumber is v read so when e is a JSON column, else v.
func jsonColumnNumber(ev Evaluator, e Expression, v interface{}, target string) interface{} {
	if v == nil || !isColumnRef(e) {
		return v
	}
	je, ok := ev.(JSONColumnNumberEvaluator)
	if !ok {
		return v
	}
	if n, ok := je.JSONColumnNumber(e, v, target); ok {
		return n
	}
	return v
}
