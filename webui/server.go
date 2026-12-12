package main

import (
	"bytes"
	"crypto/rand"
	"crypto/subtle"
	"embed"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"html/template"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/util"
)

//go:embed templates/index.html static/*
var embeddedWebUIAssets embed.FS

const webUIVersion = "0.7.1"

// Server holds the web UI server state
type Server struct {
	db           *engine.DB
	history      []QueryRecord
	savedQueries map[string]SavedQuery
	tmpl         *template.Template
	tokens       *tokenStore
	limiter      *rateLimiter
	// ipLimiter throttles requests per source IP *before* token resolution so
	// unauthenticated request floods (invalid tokens) are limited too.
	ipLimiter *rateLimiter
	// unauthAuditLimiter caps how many "unauthorized" audit records a single
	// source IP can generate, preventing audit-log flooding via garbage tokens.
	unauthAuditLimiter *rateLimiter
	audit              *auditLog
	tokenTTL           time.Duration
	authEnabled        bool
	// trustProxyHeaders controls whether X-Forwarded-For is honored when
	// deriving the client IP. Off by default: the header is client-controlled
	// and must only be trusted behind a trusted reverse proxy.
	trustProxyHeaders bool
	stopCh            chan struct{}
	stopOnce          sync.Once
	mu                sync.RWMutex
}

// SavedQuery represents a saved query
type SavedQuery struct {
	Name        string    `json:"name"`
	Query       string    `json:"query"`
	Description string    `json:"description"`
	CreatedAt   time.Time `json:"created_at"`
	// Owner is the principal ID that saved the query ("" when auth is off).
	Owner string `json:"-"`
}

// QueryRecord represents a query in history
type QueryRecord struct {
	Query     string    `json:"query"`
	Timestamp time.Time `json:"timestamp"`
	Duration  string    `json:"duration"`
	Rows      int       `json:"rows"`
	// Owner is the principal ID that ran the query ("" when auth is off).
	Owner string `json:"-"`
}

// History and saved queries hold SQL text, including literals the author
// wrote into tables other users may not read. They used to be global, so a
// read-only token restricted to one table read an admin's INSERT into a
// sensitive table through /api/history (F05). Records now carry their
// owner: a principal sees its own records, admins see all, and with auth
// disabled (single-user mode) everything stays visible.

// requestOwner returns the principal ID recorded as a record's owner.
func requestOwner(r *http.Request) string {
	if p, ok := principalFromRequest(r); ok {
		return p.ID
	}
	return ""
}

// canAccessOwned reports whether the request may read or change a record
// owned by owner.
func canAccessOwned(r *http.Request, owner string) bool {
	p, ok := principalFromRequest(r)
	if !ok {
		return true
	}
	return p.Role == RoleAdmin || p.ID == owner
}

// QueryRequest represents a query request
type QueryRequest struct {
	Query string `json:"query"`
}

// QueryResponse represents a query response
type QueryResponse struct {
	Success  bool            `json:"success"`
	Message  string          `json:"message,omitempty"`
	Columns  []string        `json:"columns,omitempty"`
	Rows     [][]interface{} `json:"rows,omitempty"`
	Duration string          `json:"duration"`
	RowCount int             `json:"rowCount"`
}

// SchemaInfo represents database schema
type SchemaInfo struct {
	Tables []TableInfo `json:"tables"`
}

// TableInfo represents table information
type TableInfo struct {
	Name    string       `json:"name"`
	Columns []ColumnInfo `json:"columns"`
}

// ColumnInfo represents column information
type ColumnInfo struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

const (
	authCookieName = "cobaltdb_webui_token"

	maxWebUIJSONBodyBytes   = 1 << 20
	maxWebUIImportBytes     = 10 << 20
	maxWebUIHeaderBytes     = 1 << 20
	maxWebUITokenBytes      = 1024
	maxWebUIResultRows      = 1000
	maxWebUIQueryBytes      = 10000
	maxWebUISavedQueries    = 1000
	maxWebUISavedName       = 256
	maxWebUISavedQuery      = 10000
	maxWebUISavedDesc       = 2048
	maxWebUIIdentifier      = 256
	maxWebUIWhereTerms      = 64
	maxWebUITokenName       = 256
	maxWebUIAllowListTables = 256

	// Defaults for the hardening subsystems (overridable via flags).
	defaultWebUITokenTTL            = 24 * time.Hour
	defaultWebUIRatePerMin          = 120
	defaultWebUIRateBurst           = 30
	webUIAuditRingSize              = 1000
	webUIAuditMaxSQL                = 4096
	maxWebUIAdminMintTokens         = 256
	defaultTokenExpirySweepInterval = 5 * time.Minute

	// Cap on "unauthorized" audit records per source IP (per minute, with a
	// small burst) so invalid-token floods cannot fill the audit log.
	unauthAuditPerMinute = 10
	unauthAuditBurst     = 5
)

var tokenExpirySweepInterval = defaultTokenExpirySweepInterval

// toUpperFast is deprecated: use util.ToUpperFast.
func toUpperFast(s string) string { return util.ToUpperFast(s) }

var webUIListenAndServe = func(server *http.Server) error { return server.ListenAndServe() }
var webUIRun = runWebUI
var webUIOpen = engine.Open
var webUIParseTemplates = template.ParseFiles
var webUIRandomRead = rand.Read
var webUIExit = func(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() { webUIExit(webUIRun()) }

func runWebUI() error {
	addr := flag.String("addr", "127.0.0.1:8080", "HTTP listen address")
	tokenFlag := flag.String("token", "", "Web UI bootstrap admin token (defaults to COBALTDB_WEBUI_TOKEN or a generated token)")
	insecureNoAuth := flag.Bool("insecure-no-auth", false, "disable token auth (unsafe; for trusted local development only)")
	tokenTTL := flag.Duration("token-ttl", defaultWebUITokenTTL, "lifetime of minted tokens (0 = no expiry); the bootstrap token never expires")
	ratePerMin := flag.Int("rate-limit", defaultWebUIRatePerMin, "max API requests per principal per minute (0 = unlimited)")
	rateBurst := flag.Int("rate-burst", defaultWebUIRateBurst, "burst allowance for the per-principal rate limiter")
	trustProxyHeaders := flag.Bool("trust-proxy-headers", false, "trust X-Forwarded-For for client IPs (enable only behind a trusted reverse proxy)")
	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), "Usage: webui [flags] <database_file>\n\n")
		flag.PrintDefaults()
		fmt.Fprintf(flag.CommandLine.Output(), "\nExample: webui -addr 127.0.0.1:8080 mydb.db\n")
	}
	flag.Parse()

	if err := validateWebUIListenAddress(*addr); err != nil {
		return err
	}
	if *insecureNoAuth {
		return fmt.Errorf("--insecure-no-auth is unsafe and is not supported")
	}

	if flag.NArg() < 1 {
		flag.Usage()
		return fmt.Errorf("database file is required")
	}

	dbPath := flag.Arg(0)

	apiToken := strings.TrimSpace(*tokenFlag)
	if apiToken == "" {
		apiToken = strings.TrimSpace(os.Getenv("COBALTDB_WEBUI_TOKEN"))
	}
	authEnabled := !*insecureNoAuth
	if authEnabled && apiToken == "" {
		generatedToken, err := generateToken(24)
		if err != nil {
			return fmt.Errorf("failed to generate access token: %w", err)
		}
		apiToken = generatedToken
	}

	// Open database
	db, err := webUIOpen(dbPath, nil)
	if err != nil {
		return fmt.Errorf("failed to open database: %w", err)
	}

	server := &Server{
		db:                 db,
		history:            make([]QueryRecord, 0),
		savedQueries:       make(map[string]SavedQuery),
		tokens:             newTokenStore(),
		limiter:            newRateLimiter(*ratePerMin, *rateBurst),
		ipLimiter:          newRateLimiter(*ratePerMin, *rateBurst),
		unauthAuditLimiter: newRateLimiter(unauthAuditPerMinute, unauthAuditBurst),
		audit:              newAuditLog(os.Stderr, webUIAuditRingSize, webUIAuditMaxSQL),
		authEnabled:        authEnabled,
		trustProxyHeaders:  *trustProxyHeaders,
		stopCh:             make(chan struct{}),
	}
	defer server.stop()
	// The bootstrap token is an admin credential that never expires, so the
	// operator is never locked out of token management.
	server.tokens.setBootstrap(apiToken)

	// Load templates: prefer disk override if running from repo root, else fall
	// back to embedded assets so the binary works from any working directory.
	tmpl, err := webUIParseTemplates("webui/templates/index.html")
	if err != nil && errors.Is(err, os.ErrNotExist) {
		tmpl, err = template.ParseFS(embeddedWebUIAssets, "templates/index.html")
	}
	if err != nil {
		if closeErr := db.Close(); closeErr != nil {
			log.Printf("Failed to close database: %v", closeErr)
		}
		return fmt.Errorf("failed to load templates: %w", err)
	}
	server.tmpl = tmpl

	// Setup routes
	mux := http.NewServeMux()
	var staticHandler http.Handler
	if info, statErr := os.Stat("webui/static"); statErr == nil && info.IsDir() {
		staticHandler = http.FileServer(http.Dir("webui/static"))
	} else if sub, subErr := fs.Sub(embeddedWebUIAssets, "static"); subErr == nil {
		staticHandler = http.FileServer(http.FS(sub))
	} else {
		staticHandler = http.FileServer(http.Dir("webui/static"))
	}
	mux.Handle("/static/", staticCacheHandler(http.StripPrefix("/static/", staticHandler)))

	mux.HandleFunc("/", server.handleIndex)
	mux.HandleFunc("/api/query", server.handleQuery)
	mux.HandleFunc("/api/schema", server.handleSchema)
	mux.HandleFunc("/api/history", server.handleHistory)
	mux.HandleFunc("/api/tables/", server.handleTableInfo)
	mux.HandleFunc("/api/export/csv", server.handleExportCSV)
	mux.HandleFunc("/api/export/json", server.handleExportJSON)
	mux.HandleFunc("/api/saved-queries", server.handleSavedQueries)
	mux.HandleFunc("/api/saved-queries/", server.handleSavedQuery)
	mux.HandleFunc("/api/export-saved-queries", server.handleExportSavedQueries)
	mux.HandleFunc("/api/import-saved-queries", server.handleImportSavedQueries)
	mux.HandleFunc("/api/update-row", server.handleUpdateRow)
	// Current principal — lets the UI show admin-only controls.
	mux.HandleFunc("/api/me", server.handleMe)
	// Admin-only token management + audit (RBAC enforced inside the handlers).
	mux.HandleFunc("/api/admin/tokens", server.handleAdminTokens)
	mux.HandleFunc("/api/admin/tokens/", server.handleAdminToken)
	mux.HandleFunc("/api/admin/audit", server.handleAdminAudit)

	handler := http.Handler(mux)
	if authEnabled {
		handler = server.authMiddleware(handler)
		server.startTokenExpirySweeper()
	}

	fmt.Printf("CobaltDB Web UI starting...\n")
	fmt.Printf("Database: %s\n", dbPath)
	fmt.Printf("Bind: %s\n", *addr)
	if authEnabled {
		fmt.Printf("Token auth: enabled (bootstrap admin token; mint scoped tokens via /api/admin/tokens)\n")
		if server.limiter.enabled() {
			fmt.Printf("Rate limit: %d req/min per principal (burst %d)\n", *ratePerMin, *rateBurst)
		}
		if *tokenTTL > 0 {
			fmt.Printf("Minted-token TTL: %s\n", *tokenTTL)
		}
		// Create a unique 0600 file instead of following a predictable path in a
		// shared temporary directory. The file contains a bearer credential, so
		// an attacker-controlled pre-existing path must never receive it.
		tokenURL := fmt.Sprintf("http://%s/?token=%s", *addr, apiToken)
		tokenPath, tokenFileErr := writeBootstrapTokenFile(os.TempDir(), tokenURL)
		if tokenFileErr != nil {
			// Best-effort: print a truncated token as last resort.
			maskedToken := apiToken
			if len(apiToken) > 8 {
				maskedToken = apiToken[:8] + "..."
			}
			fmt.Printf("Open http://%s/?token=%s in your browser\n", *addr, maskedToken)
			fmt.Printf("Tip: token query parameter is converted to an HttpOnly cookie automatically\n")
		} else {
			defer func() { _ = os.Remove(tokenPath) }() // #nosec G703 — tokenPath is os.TempDir() + a static suffix, not user-controlled
			fmt.Printf("Token URL written to %s (0600 permissions)\n", tokenPath)
			fmt.Printf("Open that file in a secure editor, or visit http://%s/ and paste the token manually\n", *addr)
		}
	} else {
		fmt.Printf("Token auth: DISABLED (unsafe)\n")
		fmt.Printf("Open http://%s in your browser\n", *addr)
	}
	server.tokenTTL = *tokenTTL

	httpServer := &http.Server{
		Addr:              *addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    maxWebUIHeaderBytes,
	}
	if err := webUIListenAndServe(httpServer); err != nil && !errors.Is(err, http.ErrServerClosed) {
		if closeErr := db.Close(); closeErr != nil {
			log.Printf("Failed to close database: %v", closeErr)
		}
		return fmt.Errorf("server error: %w", err)
	}
	return db.Close()
}

func validateWebUIListenAddress(address string) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("invalid Web UI listen address %q: %w", address, err)
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip := net.ParseIP(host)
	if ip != nil && ip.IsLoopback() {
		return nil
	}
	return fmt.Errorf("refusing cleartext Web UI listen address %q: bind to localhost/loopback or terminate TLS at a trusted local reverse proxy", address)
}

func staticCacheHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "public, max-age=3600")
		w.Header().Set("Expires", time.Now().UTC().Add(time.Hour).Format(http.TimeFormat))
		next.ServeHTTP(w, r)
	})
}

func writeBootstrapTokenFile(dir, tokenURL string) (path string, err error) {
	file, err := os.CreateTemp(dir, "cobaltdb-webui-token-*")
	if err != nil {
		return "", fmt.Errorf("create bootstrap token file: %w", err)
	}
	path = file.Name()
	defer func() {
		if closeErr := file.Close(); err == nil && closeErr != nil {
			err = fmt.Errorf("close bootstrap token file: %w", closeErr)
		}
		if err != nil {
			_ = os.Remove(path)
		}
	}()

	if err = file.Chmod(0600); err != nil {
		return path, fmt.Errorf("secure bootstrap token file: %w", err)
	}
	if _, err = io.WriteString(file, tokenURL+"\n"); err != nil {
		return path, fmt.Errorf("write bootstrap token file: %w", err)
	}
	if err = file.Sync(); err != nil {
		return path, fmt.Errorf("sync bootstrap token file: %w", err)
	}
	return path, nil
}

func generateToken(size int) (string, error) {
	tokenBytes := make([]byte, size)
	if _, err := webUIRandomRead(tokenBytes); err != nil {
		return "", fmt.Errorf("failed to generate random token: %w", err)
	}
	return hex.EncodeToString(tokenBytes), nil
}

// startTokenExpirySweeper periodically purges expired tokens so the store does
// not accumulate dead records over a long-lived server.
func (s *Server) startTokenExpirySweeper() {
	if s.tokens == nil {
		return
	}
	if s.stopCh == nil {
		s.stopCh = make(chan struct{})
	}
	stopCh := s.stopCh
	go func() {
		ticker := time.NewTicker(tokenExpirySweepInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				s.tokens.purgeExpired()
			}
		}
	}()
}

// stop terminates background goroutines owned by Server (idempotent).
func (s *Server) stop() {
	s.stopOnce.Do(func() {
		if s.stopCh != nil {
			close(s.stopCh)
		}
	})
}

// csrfSafeMethod reports whether the HTTP method is inherently safe from
// cross-site request forgery (GET, HEAD, OPTIONS are read-only per HTTP spec).
func csrfSafeMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return true
	}
	return false
}

// csrfOriginAllowed checks that, when an Origin header is present on a mutating
// request, it matches the server's own origin. This is the second layer of CSRF
// defense after SameSite=Strict on the auth cookie.
//
// Browsers send Origin on all cross-origin POST/PUT/DELETE/PATCH requests (and
// also on some same-origin requests — that's fine, we just skip the check when
// the header is absent since same-origin HTML forms can't set it historically).
func (s *Server) csrfOriginAllowed(r *http.Request) bool {
	if csrfSafeMethod(r.Method) {
		return true
	}
	// Only validate on API paths (not static assets or the index page).
	if !strings.HasPrefix(r.URL.Path, "/api/") {
		return true
	}
	origin := r.Header.Get("Origin")
	if origin == "" {
		// No Origin header: the request is same-origin (browser fetch, form POST
		// from the same site). Allow.
		return true
	}
	// Build our own origin from the request.
	scheme := "http"
	if requestUsesHTTPS(r) {
		scheme = "https"
	}
	host := r.Host
	if host == "" {
		host = r.Header.Get("X-Forwarded-Host")
	}
	if host == "" {
		return true // can't determine — allow (defence in depth, not sole guard)
	}
	selfOrigin := scheme + "://" + host
	return origin == selfOrigin
}

func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.authEnabled {
			next.ServeHTTP(w, r)
			return
		}

		// IP-keyed rate limiting applied BEFORE token resolution: requests with
		// missing/invalid tokens must not bypass the limiter (unauthenticated
		// request floods previously skipped it entirely).
		ip := ipRateKey(s.clientIP(r))
		if !s.ipLimiter.allow("ip:" + ip) {
			s.writeRateLimited(w, r)
			return
		}

		token := s.extractToken(r)
		p, ok := s.tokens.resolve(token)
		if !ok {
			// Rate-limit "unauthorized" audit records per source IP so an
			// attacker cannot flood the audit log with garbage tokens.
			if s.unauthAuditLimiter == nil || s.unauthAuditLimiter.allow("unauth:"+ip) {
				s.recordAudit(r, principal{}, classRead, "", "denied", "unauthorized")
			}
			s.writeUnauthorized(w, r)
			return
		}

		// Per-principal rate limiting (keyed by token ID, not raw token).
		if !s.limiter.allow(p.ID) {
			s.recordAudit(r, p, classRead, "", "denied", "rate limited")
			s.writeRateLimited(w, r)
			return
		}

		// CSRF origin validation for mutating API requests.
		// This is a second layer after SameSite=Strict on the auth cookie.
		if !s.csrfOriginAllowed(r) {
			s.recordAudit(r, p, classRead, "", "denied", "csrf origin mismatch")
			http.Error(w, `{"error":"csrf origin mismatch"}`, http.StatusForbidden)
			return
		}

		// Convert a query-string token into an HttpOnly cookie and strip it from
		// the browser URL on the first interactive load.
		queryToken := strings.TrimSpace(r.URL.Query().Get("token"))
		if queryToken != "" && subtleConstantEq(queryToken, token) {
			// #nosec G124 -- Secure is set for HTTPS and HTTPS proxy requests; plain HTTP local UI needs a usable cookie.
			http.SetCookie(w, &http.Cookie{
				Name:     authCookieName,
				Value:    queryToken,
				Path:     "/",
				Secure:   requestUsesHTTPS(r),
				HttpOnly: true,
				SameSite: http.SameSiteStrictMode,
			})

			if r.Method == http.MethodGet && !strings.HasPrefix(r.URL.Path, "/api/") {
				cleanURL := *r.URL
				query := cleanURL.Query()
				query.Del("token")
				cleanURL.RawQuery = query.Encode()
				http.Redirect(w, r, "/", http.StatusFound)
				return
			}
		}

		next.ServeHTTP(w, withPrincipal(r, p))
	})
}

// subtleConstantEq compares two strings in constant time.
func subtleConstantEq(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// effectivePrincipal returns the principal stored by the middleware, or — when
// auth is disabled — a synthetic admin so handlers behave uniformly.
func (s *Server) effectivePrincipal(r *http.Request) principal {
	if p, ok := principalFromRequest(r); ok {
		return p
	}
	return principal{ID: "anonymous", Name: "anonymous", Role: RoleAdmin}
}

// recordAudit emits one audit event if auditing is configured.
func (s *Server) recordAudit(r *http.Request, p principal, class queryClass, sql, outcome, detail string) {
	if s.audit == nil {
		return
	}
	ev := auditEvent{
		PrincipalID: p.ID,
		Principal:   p.Name,
		Role:        p.Role,
		RemoteAddr:  s.clientIP(r),
		Method:      r.Method,
		Path:        r.URL.Path,
		Outcome:     outcome,
		Detail:      detail,
	}
	if sql != "" {
		ev.QueryClass = class.String()
		ev.SQL = sql
	}
	s.audit.record(ev)
}

// authorizeQueryReason enforces, in order: RBAC by statement class, then (for
// non-admin tokens carrying a table allow-list) that every base table the
// statement touches is allow-listed. It returns a human-readable denial reason.
// Table extraction is fail-closed: a statement that cannot be parsed/understood
// for a restricted principal is denied.
func (s *Server) authorizeQueryReason(r *http.Request, sql string) (principal, queryClass, string, bool) {
	p := s.effectivePrincipal(r)
	class := classifyQuery(sql)
	if !p.Role.allows(class) {
		return p, class, "insufficient role", false
	}
	if !p.tableRestricted() {
		return p, class, "", true
	}
	tables, err := extractTableRefs(sql)
	if err != nil {
		// Fail closed: if we cannot determine which tables are touched, a
		// table-restricted principal must not run the statement.
		return p, class, "statement not permitted under table allow-list", false
	}
	for _, t := range tables {
		if !p.allowsTable(t) {
			return p, class, fmt.Sprintf("table %q is not in this token's allow-list", t), false
		}
	}
	return p, class, "", true
}

// clientIP returns the caller's address for auditing and rate limiting.
// X-Forwarded-For is attacker-controlled, so it is only honored when the
// operator explicitly opted in via -trust-proxy-headers (i.e. the UI is known
// to sit behind a trusted reverse proxy); otherwise the transport-level
// RemoteAddr is used.
func (s *Server) clientIP(r *http.Request) string {
	if r == nil {
		return ""
	}
	if s != nil && s.trustProxyHeaders {
		if fwd := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); fwd != "" {
			if i := strings.IndexByte(fwd, ','); i >= 0 {
				return strings.TrimSpace(fwd[:i])
			}
			return fwd
		}
	}
	return r.RemoteAddr
}

// ipRateKey normalizes an address to a host-only rate-limit key.
func ipRateKey(addr string) string {
	if host, _, err := net.SplitHostPort(addr); err == nil {
		return host
	}
	return addr
}

func requestUsesHTTPS(r *http.Request) bool {
	if r.TLS != nil {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")), "https")
}

func (s *Server) extractToken(r *http.Request) string {
	if authHeader := strings.TrimSpace(r.Header.Get("Authorization")); authHeader != "" {
		parts := strings.SplitN(authHeader, " ", 2)
		if len(parts) == 2 && strings.EqualFold(parts[0], "Bearer") {
			return strings.TrimSpace(parts[1])
		}
	}

	if headerToken := strings.TrimSpace(r.Header.Get("X-CobaltDB-Token")); headerToken != "" {
		return headerToken
	}

	if cookie, err := r.Cookie(authCookieName); err == nil {
		if cookieToken := strings.TrimSpace(cookie.Value); cookieToken != "" {
			return cookieToken
		}
	}

	return strings.TrimSpace(r.URL.Query().Get("token"))
}

func (s *Server) writeRateLimited(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Retry-After", "1")
	if strings.HasPrefix(r.URL.Path, "/api/") {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"success": false,
			"message": "Rate limit exceeded; slow down and retry",
		})
		return
	}
	http.Error(w, "Rate limit exceeded", http.StatusTooManyRequests)
}

func quoteSQLIdentifier(identifier string) (string, error) {
	if identifier == "" || strings.ContainsRune(identifier, 0) {
		return "", fmt.Errorf("identifier must be non-empty and cannot contain NUL")
	}
	if len(identifier) > maxWebUIIdentifier {
		return "", fmt.Errorf("identifier too large")
	}
	escaped := strings.ReplaceAll(identifier, `\`, `\\`)
	escaped = strings.ReplaceAll(escaped, `"`, `\"`)
	return `"` + escaped + `"`, nil
}

func (s *Server) writeUnauthorized(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/api/") {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"success": false,
			"message": "Unauthorized: provide token using query param, Authorization bearer token, or X-CobaltDB-Token header",
		})
		return
	}
	http.Error(w, "Unauthorized: open this URL with ?token=<token>", http.StatusUnauthorized)
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}

	data := struct {
		DatabasePath string
		Version      string
	}{
		DatabasePath: s.db.Path(),
		Version:      webUIVersion,
	}

	if err := s.tmpl.Execute(w, data); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req QueryRequest
	if !decodeJSONRequest(w, r, &req) {
		return
	}

	query := strings.TrimSpace(req.Query)
	if err := validateWebUIQuery(query); err != nil {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(QueryResponse{
			Success: false,
			Message: err.Error(),
		}); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}

	// RBAC + table allow-list: enforce the principal's role and table scope.
	principal, class, reason, allowed := s.authorizeQueryReason(r, query)
	if !allowed {
		s.recordAudit(r, principal, class, query, "denied", reason)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		if err := json.NewEncoder(w).Encode(QueryResponse{
			Success: false,
			Message: "Forbidden: " + reason,
		}); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}

	start := time.Now()
	ctx := r.Context()

	// Route on the same classification the authorization used (single source
	// of truth): reads return rows and must go through Query; everything else
	// goes through Exec. The previous hand-rolled HasPrefix list omitted DESC
	// (and PRAGMA/VALUES), so "DESC t" was authorized as a read but executed
	// via Exec, failing with "use Query() instead of Exec()...".
	isSelect := class == classRead

	resp := QueryResponse{Success: true}

	if isSelect {
		// Execute SELECT query
		rows, err := s.db.Query(ctx, query)
		duration := time.Since(start)
		resp.Duration = formatDuration(duration)

		if err != nil {
			resp.Success = false
			resp.Message = err.Error()
		} else if rows != nil {
			defer rows.Close()
			// Get column names
			resp.Columns = rows.Columns()

			// Fetch rows
			rowCount := 0
			for rows.Next() {
				if rowCount >= maxWebUIResultRows {
					resp.Message = fmt.Sprintf("Result truncated to first %d rows", maxWebUIResultRows)
					break
				}
				// Create slice to hold values
				values := make([]interface{}, len(resp.Columns))
				valuePtrs := make([]interface{}, len(resp.Columns))
				for i := range values {
					valuePtrs[i] = &values[i]
				}

				if err := rows.Scan(valuePtrs...); err != nil {
					resp.Success = false
					resp.Message = err.Error()
					break
				}
				resp.Rows = append(resp.Rows, values)
				rowCount++
			}
			resp.RowCount = rowCount
		}
	} else {
		// Execute non-SELECT query
		_, err := s.db.Exec(ctx, query)
		duration := time.Since(start)
		resp.Duration = formatDuration(duration)

		if err != nil {
			resp.Success = false
			resp.Message = err.Error()
		} else {
			// Return affected rows info
			resp.Columns = []string{"Result"}
			resp.Rows = [][]interface{}{{"Query executed successfully"}}
			resp.RowCount = 1
		}
	}

	// Add to history
	if resp.Success {
		s.addToHistoryFor(requestOwner(r), query, resp.Duration, resp.RowCount)
		s.recordAudit(r, principal, class, query, "allowed", "")
	} else {
		s.recordAudit(r, principal, class, query, "error", resp.Message)
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (s *Server) handleSchema(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	p := s.effectivePrincipal(r)
	tables := s.db.Tables()

	schema := SchemaInfo{
		Tables: make([]TableInfo, 0, len(tables)),
	}

	for _, tableName := range tables {
		// Per-token table allow-list: a restricted token must not enumerate or
		// probe tables outside its scope (handleQuery already enforces this
		// for SQL; the schema endpoint must not be a side channel).
		if p.tableRestricted() && !p.allowsTable(tableName) {
			continue
		}
		tableInfo := TableInfo{Name: tableName}

		// Try to get column info by querying
		ctx := r.Context()
		quotedTable, err := quoteSQLIdentifier(tableName)
		if err != nil {
			continue
		}
		rows, err := s.db.Query(ctx, fmt.Sprintf("SELECT * FROM %s LIMIT 0", quotedTable))
		if err == nil && rows != nil {
			cols := rows.Columns()
			for _, col := range cols {
				tableInfo.Columns = append(tableInfo.Columns, ColumnInfo{
					Name: col,
					Type: "TEXT", // Default type
				})
			}
			if err := rows.Close(); err != nil {
				continue
			}
		}

		schema.Tables = append(schema.Tables, tableInfo)
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(schema); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (s *Server) handleHistory(w http.ResponseWriter, r *http.Request) {
	s.mu.RLock()
	history := make([]QueryRecord, 0, len(s.history))
	for _, rec := range s.history {
		if canAccessOwned(r, rec.Owner) {
			history = append(history, rec)
		}
	}
	s.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	writeJSON(w, history)
}

func (s *Server) handleTableInfo(w http.ResponseWriter, r *http.Request) {
	tableName := strings.TrimPrefix(r.URL.Path, "/api/tables/")
	if tableName == "" {
		http.Error(w, "Table name required", http.StatusBadRequest)
		return
	}

	quotedTable, err := quoteSQLIdentifier(tableName)
	if err != nil {
		http.Error(w, "invalid table name", http.StatusBadRequest)
		return
	}

	// Per-token table allow-list: reject metadata probes for tables outside a
	// restricted token's scope, and audit the denial.
	p := s.effectivePrincipal(r)
	if p.tableRestricted() && !p.allowsTable(tableName) {
		s.recordAudit(r, p, classRead, "", "denied",
			fmt.Sprintf("table %q is not in this token's allow-list", strings.ToLower(strings.TrimSpace(tableName))))
		http.Error(w, "forbidden: table not in allow-list", http.StatusForbidden)
		return
	}

	// Get column info by querying
	ctx := r.Context()
	rows, err := s.db.Query(ctx, fmt.Sprintf("SELECT * FROM %s LIMIT 0", quotedTable))
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	cols := rows.Columns()
	if err := rows.Close(); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	tableInfo := TableInfo{
		Name:    tableName,
		Columns: make([]ColumnInfo, 0, len(cols)),
	}

	for _, col := range cols {
		tableInfo.Columns = append(tableInfo.Columns, ColumnInfo{
			Name: col,
			Type: "TEXT",
		})
	}

	w.Header().Set("Content-Type", "application/json")
	writeJSON(w, tableInfo)
}

// sanitizeCSVField neutralizes CSV/spreadsheet formula injection (CWE-1236).
// A cell whose first character is one of =, +, -, @, or a control character is
// interpreted as a formula by Excel/LibreOffice/Sheets; prefix it with a single
// quote so it is treated as literal text on import.
func sanitizeCSVField(s string) string {
	if s == "" {
		return s
	}
	switch s[0] {
	case '=', '+', '-', '@', '\t', '\r', '\n':
		return "'" + s
	}
	return s
}

func (s *Server) handleExportCSV(w http.ResponseWriter, r *http.Request) {
	query := strings.TrimSpace(r.URL.Query().Get("query"))
	if err := validateWebUIQuery(query); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if p, class, reason, ok := s.authorizeQueryReason(r, query); !ok {
		s.recordAudit(r, p, class, query, "denied", reason)
		http.Error(w, "forbidden: "+reason, http.StatusForbidden)
		return
	} else {
		s.recordAudit(r, p, class, query, "allowed", "export csv")
	}

	ctx := r.Context()
	rows, err := s.db.Query(ctx, query)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	columns := rows.Columns()
	exportRows, truncated, err := collectWebUIExportRows(rows, len(columns))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	var buf bytes.Buffer
	writer := csv.NewWriter(&buf)
	headerRow := make([]string, len(columns))
	for i, col := range columns {
		headerRow[i] = sanitizeCSVField(col)
	}
	if err := writer.Write(headerRow); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	for _, values := range exportRows {
		rowStr := make([]string, len(values))
		for i, v := range values {
			if v == nil {
				rowStr[i] = "NULL"
			} else {
				rowStr[i] = sanitizeCSVField(fmt.Sprintf("%v", v))
			}
		}
		if err := writer.Write(rowStr); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/csv")
	w.Header().Set("Content-Disposition", "attachment; filename=export.csv")
	if truncated {
		w.Header().Set("X-CobaltDB-Truncated", "true")
	}
	if _, err := w.Write(buf.Bytes()); err != nil {
		return
	}
}

func (s *Server) handleExportJSON(w http.ResponseWriter, r *http.Request) {
	query := strings.TrimSpace(r.URL.Query().Get("query"))
	if err := validateWebUIQuery(query); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if p, class, reason, ok := s.authorizeQueryReason(r, query); !ok {
		s.recordAudit(r, p, class, query, "denied", reason)
		http.Error(w, "forbidden: "+reason, http.StatusForbidden)
		return
	} else {
		s.recordAudit(r, p, class, query, "allowed", "export json")
	}

	ctx := r.Context()
	rows, err := s.db.Query(ctx, query)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	columns := rows.Columns()
	exportRows, truncated, err := collectWebUIExportRows(rows, len(columns))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	jsonRows := make([]map[string]interface{}, 0, len(exportRows))
	for _, values := range exportRows {
		row := make(map[string]interface{})
		for i, col := range columns {
			row[col] = values[i]
		}
		jsonRows = append(jsonRows, row)
	}

	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(jsonRows); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Disposition", "attachment; filename=export.json")
	if truncated {
		w.Header().Set("X-CobaltDB-Truncated", "true")
	}
	if _, err := w.Write(buf.Bytes()); err != nil {
		return
	}
}

func collectWebUIExportRows(rows *engine.Rows, columnCount int) ([][]interface{}, bool, error) {
	exportRows := make([][]interface{}, 0, maxWebUIResultRows)
	truncated := false
	for rows.Next() {
		if len(exportRows) >= maxWebUIResultRows {
			truncated = true
			break
		}

		values := make([]interface{}, columnCount)
		valuePtrs := make([]interface{}, columnCount)
		for i := range values {
			valuePtrs[i] = &values[i]
		}

		if err := rows.Scan(valuePtrs...); err != nil {
			return nil, false, err
		}
		exportRows = append(exportRows, values)
	}
	return exportRows, truncated, nil
}

func validateWebUIQuery(query string) error {
	if strings.TrimSpace(query) == "" {
		return fmt.Errorf("empty query")
	}
	if len(query) > maxWebUIQueryBytes {
		return fmt.Errorf("query too large")
	}
	return nil
}

// addToHistoryFor records a query run by the principal with ID owner.
func (s *Server) addToHistoryFor(owner, query, duration string, rows int) {
	record := QueryRecord{
		Query:     query,
		Timestamp: time.Now(),
		Duration:  duration,
		Rows:      rows,
		Owner:     owner,
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.history = append([]QueryRecord{record}, s.history...)

	// Keep only last 100 queries
	if len(s.history) > 100 {
		s.history = s.history[:100]
	}
}

func formatDuration(d time.Duration) string {
	if d < time.Millisecond {
		return fmt.Sprintf("%d μs", d.Microseconds())
	}
	if d < time.Second {
		return fmt.Sprintf("%.2f ms", float64(d.Microseconds())/1000)
	}
	return fmt.Sprintf("%.2f s", d.Seconds())
}

func writeJSON(w http.ResponseWriter, payload interface{}) {
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func decodeJSONRequest(w http.ResponseWriter, r *http.Request, dst interface{}) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxWebUIJSONBodyBytes)
	if err := decodeSingleJSON(r.Body, dst); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, err.Error(), http.StatusBadRequest)
		}
		return false
	}
	return true
}

func decodeSingleJSON(reader io.Reader, dst interface{}) error {
	decoder := json.NewDecoder(reader)
	if err := decoder.Decode(dst); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return fmt.Errorf("input must contain a single JSON document")
	}
	return nil
}

func decodeSavedQueriesImport(file io.Reader) ([]SavedQuery, error) {
	data, err := io.ReadAll(io.LimitReader(file, maxWebUIImportBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxWebUIImportBytes {
		return nil, fmt.Errorf("saved queries import too large")
	}

	var queries []SavedQuery
	if err := decodeSingleJSON(bytes.NewReader(data), &queries); err != nil {
		return nil, err
	}
	return queries, nil
}

// handleSavedQueries handles GET and POST for saved queries
func (s *Server) handleSavedQueries(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		s.mu.RLock()
		queries := make([]SavedQuery, 0, len(s.savedQueries))
		for _, q := range s.savedQueries {
			if canAccessOwned(r, q.Owner) {
				queries = append(queries, q)
			}
		}
		s.mu.RUnlock()

		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, queries)

	case http.MethodPost:
		var req struct {
			Name        string `json:"name"`
			Query       string `json:"query"`
			Description string `json:"description"`
		}

		if !decodeJSONRequest(w, r, &req) {
			return
		}

		if req.Name == "" || req.Query == "" {
			http.Error(w, "Name and query are required", http.StatusBadRequest)
			return
		}
		sq := SavedQuery{
			Name:        req.Name,
			Query:       req.Query,
			Description: req.Description,
			CreatedAt:   time.Now(),
			Owner:       requestOwner(r),
		}
		if err := validateSavedQuery(sq); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		s.mu.Lock()
		if s.savedQueries == nil {
			s.savedQueries = make(map[string]SavedQuery)
		}
		existing, exists := s.savedQueries[sq.Name]
		if exists && !canAccessOwned(r, existing.Owner) {
			s.mu.Unlock()
			http.Error(w, "a saved query with this name belongs to another user", http.StatusForbidden)
			return
		}
		if !exists && len(s.savedQueries) >= maxWebUISavedQueries {
			s.mu.Unlock()
			http.Error(w, "too many saved queries", http.StatusBadRequest)
			return
		}
		s.savedQueries[sq.Name] = sq
		s.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, map[string]string{"status": "saved"})

	default:
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
	}
}

// handleSavedQuery handles individual saved query operations (GET, DELETE)
func (s *Server) handleSavedQuery(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/api/saved-queries/")
	if name == "" {
		http.Error(w, "Query name required", http.StatusBadRequest)
		return
	}

	switch r.Method {
	case http.MethodGet:
		s.mu.RLock()
		query, exists := s.savedQueries[name]
		s.mu.RUnlock()

		if !exists || !canAccessOwned(r, query.Owner) {
			http.Error(w, "Query not found", http.StatusNotFound)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, query)

	case http.MethodDelete:
		s.mu.Lock()
		if q, exists := s.savedQueries[name]; exists && !canAccessOwned(r, q.Owner) {
			s.mu.Unlock()
			http.Error(w, "Query not found", http.StatusNotFound)
			return
		}
		delete(s.savedQueries, name)
		s.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, map[string]string{"status": "deleted"})

	default:
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
	}
}

// handleExportSavedQueries exports all saved queries as JSON file
func (s *Server) handleExportSavedQueries(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	s.mu.RLock()
	queries := make([]SavedQuery, 0, len(s.savedQueries))
	for _, q := range s.savedQueries {
		if canAccessOwned(r, q.Owner) {
			queries = append(queries, q)
		}
	}
	s.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Disposition", "attachment; filename=saved-queries.json")
	writeJSON(w, queries)
}

// handleImportSavedQueries imports saved queries from JSON file
func (s *Server) handleImportSavedQueries(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxWebUIImportBytes)

	// Parse multipart form
	// #nosec G120 -- MaxBytesReader above caps the request body before multipart parsing.
	if err := r.ParseMultipartForm(maxWebUIImportBytes); err != nil {
		http.Error(w, "Failed to parse form", http.StatusBadRequest)
		return
	}

	file, _, err := r.FormFile("file")
	if err != nil {
		http.Error(w, "Failed to get file", http.StatusBadRequest)
		return
	}
	defer file.Close()

	queries, err := decodeSavedQueriesImport(file)
	if err != nil {
		http.Error(w, "Invalid JSON file", http.StatusBadRequest)
		return
	}
	if len(queries) > maxWebUISavedQueries {
		http.Error(w, "too many saved queries", http.StatusBadRequest)
		return
	}
	now := time.Now()
	validated := make([]SavedQuery, 0, len(queries))
	for _, q := range queries {
		if q.Name == "" && q.Query == "" && q.Description == "" {
			continue
		}
		q.CreatedAt = now
		q.Owner = requestOwner(r)
		if err := validateSavedQuery(q); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		validated = append(validated, q)
	}

	s.mu.Lock()
	if s.savedQueries == nil {
		s.savedQueries = make(map[string]SavedQuery)
	}
	newNames := make(map[string]struct{}, len(validated))
	for _, q := range validated {
		existing, exists := s.savedQueries[q.Name]
		if exists && !canAccessOwned(r, existing.Owner) {
			s.mu.Unlock()
			http.Error(w, "a saved query with this name belongs to another user", http.StatusForbidden)
			return
		}
		if !exists {
			newNames[q.Name] = struct{}{}
		}
	}
	if len(s.savedQueries)+len(newNames) > maxWebUISavedQueries {
		s.mu.Unlock()
		http.Error(w, "too many saved queries", http.StatusBadRequest)
		return
	}
	for _, q := range validated {
		s.savedQueries[q.Name] = q
	}
	s.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	writeJSON(w, map[string]string{"status": "imported", "count": fmt.Sprintf("%d", len(validated))})
}

func validateSavedQuery(q SavedQuery) error {
	if strings.TrimSpace(q.Name) == "" || strings.TrimSpace(q.Query) == "" {
		return fmt.Errorf("name and query are required")
	}
	if len(q.Name) > maxWebUISavedName {
		return fmt.Errorf("saved query name too large")
	}
	if len(q.Query) > maxWebUISavedQuery {
		return fmt.Errorf("saved query too large")
	}
	if len(q.Description) > maxWebUISavedDesc {
		return fmt.Errorf("saved query description too large")
	}
	return nil
}

// handleUpdateRow handles updating a specific row in a table
func (s *Server) handleUpdateRow(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Inline editing always issues an UPDATE — require write privileges.
	p := s.effectivePrincipal(r)
	if !p.Role.allows(classWrite) {
		s.recordAudit(r, p, classWrite, "UPDATE (inline edit)", "denied", "insufficient role")
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}

	var req struct {
		Table  string                 `json:"table"`
		Column string                 `json:"column"`
		Value  interface{}            `json:"value"`
		Where  map[string]interface{} `json:"where"`
	}

	if !decodeJSONRequest(w, r, &req) {
		return
	}
	if len(req.Where) > maxWebUIWhereTerms {
		http.Error(w, "too many where terms", http.StatusBadRequest)
		return
	}

	// Table allow-list: an inline edit targets exactly req.Table.
	if p.tableRestricted() && !p.allowsTable(req.Table) {
		s.recordAudit(r, p, classWrite, "UPDATE "+req.Table+" (inline edit)", "denied",
			fmt.Sprintf("table %q is not in this token's allow-list", strings.ToLower(strings.TrimSpace(req.Table))))
		http.Error(w, "forbidden: table not in allow-list", http.StatusForbidden)
		return
	}

	// Build WHERE clause
	var whereClauses []string
	var args []interface{}
	quotedTable, err := quoteSQLIdentifier(req.Table)
	if err != nil {
		http.Error(w, "invalid table name", http.StatusBadRequest)
		return
	}
	quotedColumn, err := quoteSQLIdentifier(req.Column)
	if err != nil {
		http.Error(w, "invalid column name", http.StatusBadRequest)
		return
	}

	for col, val := range req.Where {
		quotedCol, err := quoteSQLIdentifier(col)
		if err != nil {
			http.Error(w, "invalid where column name", http.StatusBadRequest)
			return
		}
		whereClauses = append(whereClauses, fmt.Sprintf("%s = ?", quotedCol))
		args = append(args, val)
	}
	if len(whereClauses) == 0 {
		http.Error(w, "where clause required", http.StatusBadRequest)
		return
	}

	whereStr := strings.Join(whereClauses, " AND ")

	// Build UPDATE query
	query := fmt.Sprintf("UPDATE %s SET %s = ? WHERE %s",
		quotedTable, quotedColumn, whereStr)

	// Add the new value as first arg
	args = append([]interface{}{req.Value}, args...)

	// Execute query
	ctx := r.Context()
	_, err = s.db.Exec(ctx, query, args...)

	if err != nil {
		s.recordAudit(r, p, classWrite, query, "error", err.Error())
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, map[string]interface{}{
			"success": false,
			"error":   err.Error(),
		})
		return
	}

	s.recordAudit(r, p, classWrite, query, "allowed", "inline edit")
	w.Header().Set("Content-Type", "application/json")
	writeJSON(w, map[string]interface{}{
		"success": true,
	})
}

// handleMe reports the current principal so the UI can decide which controls to
// show (e.g. the admin token panel). It exposes only non-secret metadata.
func (s *Server) handleMe(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	p := s.effectivePrincipal(r)
	w.Header().Set("Content-Type", "application/json")
	writeJSON(w, map[string]interface{}{
		"id":          p.ID,
		"name":        p.Name,
		"role":        p.Role,
		"isAdmin":     p.Role.isAdmin(),
		"authEnabled": s.authEnabled,
	})
}

// --- Admin: token management + audit log (RBAC: admin only) ---

// requireAdmin returns the principal if it has the admin role, else writes 403.
func (s *Server) requireAdmin(w http.ResponseWriter, r *http.Request) (principal, bool) {
	p := s.effectivePrincipal(r)
	if !p.Role.isAdmin() {
		s.recordAudit(r, p, classRead, "", "denied", "admin required")
		http.Error(w, "forbidden: admin role required", http.StatusForbidden)
		return principal{}, false
	}
	return p, true
}

// handleAdminTokens lists tokens (GET) or mints a new one (POST).
func (s *Server) handleAdminTokens(w http.ResponseWriter, r *http.Request) {
	admin, ok := s.requireAdmin(w, r)
	if !ok {
		return
	}

	switch r.Method {
	case http.MethodGet:
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, map[string]interface{}{"tokens": s.tokens.list()})

	case http.MethodPost:
		var req struct {
			Name   string   `json:"name"`
			Role   string   `json:"role"`
			TTL    string   `json:"ttl"`    // optional Go duration string; empty = server default
			Tables []string `json:"tables"` // optional base-table allow-list; empty = unrestricted
		}
		if !decodeJSONRequest(w, r, &req) {
			return
		}
		role, err := parseRole(req.Role)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if strings.TrimSpace(req.Name) == "" || len(req.Name) > maxWebUITokenName {
			http.Error(w, "token name required (1..256 bytes)", http.StatusBadRequest)
			return
		}
		ttl := s.tokenTTL
		if strings.TrimSpace(req.TTL) != "" {
			parsed, perr := time.ParseDuration(req.TTL)
			if perr != nil || parsed < 0 {
				http.Error(w, "invalid ttl (want a Go duration like 1h, 30m, or 0 for no expiry)", http.StatusBadRequest)
				return
			}
			ttl = parsed
		}
		if role == RoleAdmin && len(req.Tables) > 0 {
			http.Error(w, "table allow-list cannot be applied to an admin token", http.StatusBadRequest)
			return
		}
		if s.tokens.count() >= maxWebUIAdminMintTokens {
			http.Error(w, "too many tokens", http.StatusBadRequest)
			return
		}
		value, p, err := s.tokens.mint(req.Name, role, ttl, req.Tables)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		auditDetail := "mint token " + p.ID + " role=" + string(role)
		if len(p.Tables) > 0 {
			auditDetail += " tables=" + strings.Join(p.Tables, ",")
		}
		s.recordAudit(r, admin, classDDL, "", "allowed", auditDetail)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		// The raw token is surfaced exactly once; it cannot be recovered later.
		writeJSON(w, map[string]interface{}{"token": value, "principal": p})

	default:
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
	}
}

// handleAdminToken rotates (POST .../rotate) or revokes (DELETE) one token.
func (s *Server) handleAdminToken(w http.ResponseWriter, r *http.Request) {
	admin, ok := s.requireAdmin(w, r)
	if !ok {
		return
	}

	rest := strings.TrimPrefix(r.URL.Path, "/api/admin/tokens/")
	rest = strings.Trim(rest, "/")
	id := rest
	action := ""
	if i := strings.IndexByte(rest, '/'); i >= 0 {
		id = rest[:i]
		action = rest[i+1:]
	}
	if id == "" {
		http.Error(w, "token id required", http.StatusBadRequest)
		return
	}
	if id == bootstrapTokenID {
		http.Error(w, "the bootstrap token cannot be managed via the API", http.StatusBadRequest)
		return
	}

	switch {
	case r.Method == http.MethodPost && action == "rotate":
		value, p, found := s.tokens.rotate(id)
		if !found {
			http.Error(w, "token not found", http.StatusNotFound)
			return
		}
		s.recordAudit(r, admin, classDDL, "", "allowed", "rotate token "+id)
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, map[string]interface{}{"token": value, "principal": p})

	case r.Method == http.MethodDelete && action == "":
		if !s.tokens.revoke(id) {
			http.Error(w, "token not found", http.StatusNotFound)
			return
		}
		s.recordAudit(r, admin, classDDL, "", "allowed", "revoke token "+id)
		w.Header().Set("Content-Type", "application/json")
		writeJSON(w, map[string]string{"status": "revoked"})

	default:
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
	}
}

// handleAdminAudit returns the most recent audit events (admin only).
func (s *Server) handleAdminAudit(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	limit := 100
	if v := strings.TrimSpace(r.URL.Query().Get("limit")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = n
		}
	}
	w.Header().Set("Content-Type", "application/json")
	writeJSON(w, map[string]interface{}{"events": s.audit.recent(limit)})
}
