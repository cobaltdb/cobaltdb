package server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/wire"
)

func TestRateLimitHandlerIgnoresSpoofedClientHeader(t *testing.T) {
	rl := NewRateLimiter(&RateLimiterConfig{
		RPS:          1,
		Burst:        2,
		PerClient:    true,
		ClientHeader: "X-Client-ID",
	})
	defer rl.Stop()

	ps := &ProductionServer{RateLimiter: rl}
	h := ps.rateLimitHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// 5 requests from the same RemoteAddr with distinct spoofed X-Client-ID headers:
	// first request succeeds, and subsequent requests are rate-limited because
	// spoofed X-Client-ID headers are ignored and all share the same peer IP bucket.
	var okCount, limitedCount int
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest(http.MethodGet, "/health", nil)
		req.RemoteAddr = "203.0.113.10:55555"
		req.Header.Set("X-Client-ID", "spoofed-"+string(rune('a'+i)))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		switch rec.Code {
		case http.StatusOK:
			okCount++
		case http.StatusTooManyRequests:
			limitedCount++
		default:
			t.Fatalf("req %d: unexpected status %d", i, rec.Code)
		}
	}
	if okCount == 0 || limitedCount == 0 {
		t.Fatalf("expected both 200 and 429 responses (ok=%d limited=%d); spoofed X-Client-ID may have bypassed rate limit", okCount, limitedCount)
	}
}

func TestWireClientConnRevokesSessionOnReauth(t *testing.T) {
	a := auth.NewAuthenticator()
	a.Enable()
	if err := a.CreateUser("u1", "Pass1234!", false); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	srv := &Server{auth: a}
	cc := &ClientConn{Server: srv}

	res1 := cc.handleAuth(&wire.AuthMessage{Username: "u1", Password: "Pass1234!"})
	ok1, ok := res1.(*wire.AuthSuccessMessage)
	if !ok || ok1.Token == "" {
		t.Fatalf("first handleAuth failed: %#v", res1)
	}
	if _, err := a.ValidateToken(ok1.Token); err != nil {
		t.Fatalf("first token should be valid: %v", err)
	}

	// Re-authenticating on the same connection must revoke the previous token.
	res2 := cc.handleAuth(&wire.AuthMessage{Username: "u1", Password: "Pass1234!"})
	ok2, ok := res2.(*wire.AuthSuccessMessage)
	if !ok || ok2.Token == "" {
		t.Fatalf("second handleAuth failed: %#v", res2)
	}
	if _, err := a.ValidateToken(ok1.Token); err == nil {
		t.Fatal("first token remained valid after re-authentication")
	}
	if _, err := a.ValidateToken(ok2.Token); err != nil {
		t.Fatalf("second token should be valid: %v", err)
	}
}
