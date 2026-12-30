package logger

import "testing"

func TestStdlibLineLevel(t *testing.T) {
	for msg, want := range map[string]Level{
		"WARNING: TLS is disabled":                   WarnLevel,
		"[SECURITY WARNING] Authentication disabled": WarnLevel,
		"WARN: x":                     WarnLevel,
		"ERROR: database close error": ErrorLevel,
		"FATAL x":                     ErrorLevel,
		"Data directory: /x":          InfoLevel,
		"[SECURITY] Auth enabled":     InfoLevel,
		"Failed to open database":     InfoLevel,
	} {
		if got := stdlibLineLevel(msg); got != want {
			t.Errorf("%q: %v, want %v", msg, got, want)
		}
	}
}
