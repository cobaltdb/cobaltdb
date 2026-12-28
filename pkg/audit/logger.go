// Package audit provides comprehensive audit logging for CobaltDB
package audit

import (
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/logger"
)

// indexIgnoreCase returns the index of the first instance of substr in s,
// interpreted as if both strings were lowercased. It does not allocate.
func indexIgnoreCase(s, substr string) int {
	if len(substr) == 0 {
		return 0
	}
	for i := 0; i <= len(s)-len(substr); i++ {
		if strings.EqualFold(s[i:i+len(substr)], substr) {
			return i
		}
	}
	return -1
}

// EventType represents the type of audit event
type EventType int

const (
	EventQuery EventType = iota
	EventDDL
	EventDML
	EventAuth
	EventConnection
	EventSecurity
	EventAdmin
)

func (e EventType) String() string {
	switch e {
	case EventQuery:
		return "QUERY"
	case EventDDL:
		return "DDL"
	case EventDML:
		return "DML"
	case EventAuth:
		return "AUTH"
	case EventConnection:
		return "CONNECTION"
	case EventSecurity:
		return "SECURITY"
	case EventAdmin:
		return "ADMIN"
	default:
		return "UNKNOWN"
	}
}

// Event represents a single audit event
type Event struct {
	Timestamp    time.Time              `json:"timestamp"`
	Type         EventType              `json:"type"`
	EventID      string                 `json:"event_id"`
	User         string                 `json:"user"`
	ClientIP     string                 `json:"client_ip,omitempty"`
	Database     string                 `json:"database,omitempty"`
	Table        string                 `json:"table,omitempty"`
	Action       string                 `json:"action"`
	Query        string                 `json:"query,omitempty"`
	Status       string                 `json:"status"`
	Duration     time.Duration          `json:"duration,omitempty"`
	RowsAffected int64                  `json:"rows_affected,omitempty"`
	Error        string                 `json:"error,omitempty"`
	Metadata     map[string]interface{} `json:"metadata,omitempty"`
	PrevHash     string                 `json:"prev_hash,omitempty"`
	Hash         string                 `json:"hash,omitempty"`
}

// Config holds audit logging configuration
type Config struct {
	Enabled         bool
	LogFile         string
	LogFormat       string // "json" or "text"
	RotationEnabled bool
	MaxFileSize     int64 // bytes
	MaxBackups      int
	MaxAge          int         // days
	Events          []EventType // Which events to log (empty = all)
	LogQueries      bool
	LogFailedLogins bool
	LogDDL          bool
	LogConnections  bool
	SensitiveFields []string // Fields to mask in logs
	EncryptionKey   []byte   // Optional: encrypt audit log entries (nil = plaintext)
}

// DefaultConfig returns default audit configuration
func DefaultConfig() *Config {
	return &Config{
		Enabled:         false,
		LogFile:         "cobaltdb_audit.log",
		LogFormat:       "json",
		RotationEnabled: true,
		MaxFileSize:     100 * 1024 * 1024, // 100MB
		MaxBackups:      10,
		MaxAge:          30,
		LogQueries:      true,
		LogFailedLogins: true,
		LogDDL:          true,
		LogConnections:  true,
	}
}

// Logger handles audit logging
type Logger struct {
	config    *Config
	file      *os.File
	logger    *logger.Logger
	mu        sync.Mutex
	eventChan chan *Event
	stopChan  chan struct{}
	wg        sync.WaitGroup
	closeOnce sync.Once
	closed    bool
	closeMu   sync.RWMutex
	cipher    cipher.AEAD // optional encryption for log entries
	lastHash  string      // hash chain anchor for tamper-evident audit logs
	lastErr   error

	// failedWrites counts audit events that could not be durably written
	// (write or sync error). Audit logging is fire-and-forget, so this counter
	// is the programmatic signal operators should alert on — a non-zero,
	// growing value means audit records are being lost. Accessed atomically.
	failedWrites int64
}

// New creates a new audit logger
func New(config *Config, log *logger.Logger) (*Logger, error) {
	if config == nil {
		config = DefaultConfig()
	} else {
		config = normalizeAuditConfig(config)
	}

	al := &Logger{
		config:    config,
		logger:    log,
		eventChan: make(chan *Event, 1000),
		stopChan:  make(chan struct{}),
	}

	// Initialize encryption if key provided
	if len(config.EncryptionKey) > 0 {
		gcm, err := auditLogAEAD(config.EncryptionKey)
		if err != nil {
			return nil, err
		}
		al.cipher = gcm
	}

	if !config.Enabled {
		return al, nil
	}

	if err := al.openLogFile(); err != nil {
		return nil, err
	}

	al.wg.Add(1)
	go al.writer()

	return al, nil
}

func normalizeAuditConfig(config *Config) *Config {
	defaults := DefaultConfig()
	normalized := *config
	normalized.Events = append([]EventType(nil), config.Events...)
	normalized.SensitiveFields = append([]string(nil), config.SensitiveFields...)
	normalized.EncryptionKey = append([]byte(nil), config.EncryptionKey...)
	if strings.TrimSpace(normalized.LogFile) == "" {
		normalized.LogFile = defaults.LogFile
	}
	switch normalized.LogFormat {
	case "json", "text":
	default:
		normalized.LogFormat = defaults.LogFormat
	}
	if normalized.MaxFileSize <= 0 {
		normalized.MaxFileSize = defaults.MaxFileSize
	}
	if normalized.MaxBackups <= 0 {
		normalized.MaxBackups = defaults.MaxBackups
	}
	if normalized.MaxAge <= 0 {
		normalized.MaxAge = defaults.MaxAge
	}
	return &normalized
}

func (al *Logger) openLogFile() error {
	cleanPath := filepath.Clean(al.config.LogFile)
	dir := filepath.Dir(cleanPath)
	if dir != "" && dir != "." {
		if err := rejectAuditLogDirSymlinkPathComponents(dir); err != nil {
			return err
		}
		info, statErr := os.Lstat(dir)
		preexisting := statErr == nil
		if statErr != nil && !os.IsNotExist(statErr) {
			return fmt.Errorf("failed to stat audit log directory: %w", statErr)
		}
		if preexisting {
			if info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("audit log directory must not be a symlink: %s", dir)
			}
			if !info.IsDir() {
				return fmt.Errorf("audit log parent must be a directory: %s", dir)
			}
		}
		if err := os.MkdirAll(dir, 0750); err != nil {
			return fmt.Errorf("failed to create audit log directory: %w", err)
		}
		if err := os.Chmod(dir, 0750); err != nil { // #nosec G302 -- directory needs execute bits for traversal; group access is intentional for audit log administration.
			return fmt.Errorf("failed to set audit log directory permissions: %w", err)
		}
		openedInfo, err := os.Stat(dir)
		if err != nil {
			return fmt.Errorf("failed to stat audit log directory after create: %w", err)
		}
		if !openedInfo.IsDir() {
			return fmt.Errorf("audit log parent must be a directory: %s", dir)
		}
		if preexisting && !os.SameFile(info, openedInfo) {
			return fmt.Errorf("audit log directory changed while opening: %s", dir)
		}
	}

	if err := al.loadLastHash(); err != nil {
		return err
	}

	file, err := openAuditLogForAppend(al.config.LogFile)
	if err != nil {
		return fmt.Errorf("failed to open audit log file: %w", err)
	}
	if err := syncAuditLogParentDir(al.config.LogFile); err != nil {
		closeErr := file.Close()
		if closeErr != nil {
			return fmt.Errorf("failed to sync audit log directory: %w; close failed: %v", err, closeErr)
		}
		return fmt.Errorf("failed to sync audit log directory: %w", err)
	}

	al.file = file
	return nil
}

func rejectAuditLogDirSymlinkPathComponents(path string) error {
	path = filepath.Clean(path)
	if path == "." || path == string(os.PathSeparator) {
		return nil
	}

	current := "."
	if filepath.IsAbs(path) {
		current = string(os.PathSeparator)
		path = strings.TrimPrefix(path, string(os.PathSeparator))
	}
	for _, part := range strings.Split(path, string(os.PathSeparator)) {
		if part == "" || part == "." {
			continue
		}
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return fmt.Errorf("failed to stat audit log directory component: %w", err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("audit log directory component must not be a symlink: %s", current)
		}
	}
	return nil
}

func openAuditLogForAppend(path string) (*os.File, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("audit log path cannot be empty")
	}
	cleanPath := filepath.Clean(path)
	info, err := os.Lstat(cleanPath)
	if err != nil {
		if !os.IsNotExist(err) {
			return nil, err
		}
		file, createErr := os.OpenFile(cleanPath, os.O_APPEND|os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600) // #nosec G304 - path is explicit audit configuration and cleaned before use.
		if createErr != nil {
			if os.IsExist(createErr) {
				return openAuditLogForAppend(cleanPath)
			}
			return nil, createErr
		}
		if chmodErr := file.Chmod(0600); chmodErr != nil {
			_ = file.Close()
			_ = os.Remove(cleanPath)
			return nil, chmodErr
		}
		openedInfo, statErr := file.Stat()
		if statErr != nil {
			_ = file.Close()
			_ = os.Remove(cleanPath)
			return nil, statErr
		}
		if !openedInfo.Mode().IsRegular() {
			_ = file.Close()
			_ = os.Remove(cleanPath)
			return nil, fmt.Errorf("audit log must be a regular file: %s", cleanPath)
		}
		return file, nil
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("audit log must not be a symlink: %s", cleanPath)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("audit log must be a regular file: %s", cleanPath)
	}

	file, err := os.OpenFile(cleanPath, os.O_APPEND|os.O_WRONLY, 0600) // #nosec G304 - path is explicit audit configuration and validated before use.
	if err != nil {
		return nil, err
	}
	openedInfo, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if !openedInfo.Mode().IsRegular() {
		_ = file.Close()
		return nil, fmt.Errorf("audit log must be a regular file: %s", cleanPath)
	}
	if !os.SameFile(info, openedInfo) {
		_ = file.Close()
		return nil, fmt.Errorf("audit log changed while opening: %s", cleanPath)
	}
	if err := file.Chmod(0600); err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

func (al *Logger) loadLastHash() error {
	info, err := os.Stat(al.config.LogFile)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("failed to stat audit log file: %w", err)
	}
	if info.Size() == 0 {
		return nil
	}

	if al.config.LogFormat == "text" {
		lastHash, err := readLastTextAuditHash(al.config.LogFile, al.cipher)
		if err != nil {
			return err
		}
		al.lastHash = lastHash
		return nil
	}

	result, err := VerifyLogFile(al.config.LogFile, al.config.EncryptionKey)
	if err != nil {
		return fmt.Errorf("failed to verify existing audit log: %w", err)
	}
	al.lastHash = result.LastHash
	return nil
}

// Log creates and logs an audit event
func (al *Logger) Log(eventType EventType, user, action string, opts ...LogOption) {
	if !al.config.Enabled {
		return
	}

	// Check if logger is closed
	al.closeMu.RLock()
	closed := al.closed
	al.closeMu.RUnlock()
	if closed {
		return
	}

	if len(al.config.Events) > 0 {
		found := false
		for _, t := range al.config.Events {
			if t == eventType {
				found = true
				break
			}
		}
		if !found {
			return
		}
	}

	event := &Event{
		Timestamp: time.Now().UTC(),
		Type:      eventType,
		User:      user,
		Action:    action,
		EventID:   generateEventID(),
		Status:    "SUCCESS",
		Metadata:  make(map[string]interface{}),
	}

	for _, opt := range opts {
		opt(event)
	}

	al.maskSensitiveData(event)

	// Options may finish after Close has drained the writer. Serialize the
	// final liveness check and submission with Close's producer shutdown.
	al.closeMu.RLock()
	defer al.closeMu.RUnlock()
	if al.closed {
		return
	}

	select {
	case al.eventChan <- event:
	default:
		// Channel full — write synchronously under lock to avoid data race on al.file
		al.mu.Lock()
		var writeErr error
		if al.file == nil {
			writeErr = errors.New("audit log file is not open")
		} else if err := al.writeEvent(event); err != nil {
			writeErr = fmt.Errorf("failed to write audit event: %w", err)
		} else if err := al.file.Sync(); err != nil {
			writeErr = fmt.Errorf("failed to sync audit log: %w", err)
		}
		al.lastErr = writeErr
		if writeErr != nil {
			atomic.AddInt64(&al.failedWrites, 1)
			if al.logger != nil {
				al.logger.Errorf("Failed to write audit event (sync fallback): %v", writeErr)
			}
		}
		al.mu.Unlock()
	}
}

// categoryFiltersActive reports whether the caller explicitly configured any of
// the boolean category toggles (as opposed to leaving all four at Go's zero value).
func (al *Logger) categoryFiltersActive() bool {
	cfg := al.config
	return cfg != nil && (cfg.LogQueries || cfg.LogDDL || cfg.LogConnections || cfg.LogFailedLogins)
}

func (al *Logger) writer() {
	defer al.wg.Done()

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	var batch []*Event
	maxBatchSize := 100

	for {
		select {
		case event := <-al.eventChan:
			batch = append(batch, event)
			if len(batch) >= maxBatchSize {
				al.flushBatch(batch)
				batch = batch[:0]
			}

		case <-ticker.C:
			if len(batch) > 0 {
				al.flushBatch(batch)
				batch = batch[:0]
			}

		case <-al.stopChan:
			for len(al.eventChan) > 0 {
				batch = append(batch, <-al.eventChan)
			}
			if len(batch) > 0 {
				al.flushBatch(batch)
			}
			return
		}
	}
}

func (al *Logger) flushBatch(events []*Event) {
	al.mu.Lock()
	defer al.mu.Unlock()

	if al.file == nil {
		// No open file — the whole batch is lost. Count it instead of dropping
		// silently so operators can detect the condition.
		if len(events) > 0 {
			atomic.AddInt64(&al.failedWrites, int64(len(events)))
			al.lastErr = errors.New("audit log file is not open")
		}
		return
	}

	var flushErr error
	for _, event := range events {
		if err := al.writeEvent(event); err != nil {
			flushErr = errors.Join(flushErr, fmt.Errorf("failed to write audit event: %w", err))
			atomic.AddInt64(&al.failedWrites, 1)
			if al.logger != nil {
				al.logger.Errorf("Failed to write audit event: %v", err)
			}
		}
	}

	if err := al.file.Sync(); err != nil {
		// A failed sync means the whole batch may not be durable.
		flushErr = errors.Join(flushErr, fmt.Errorf("failed to sync audit log: %w", err))
		atomic.AddInt64(&al.failedWrites, int64(len(events)))
		if al.logger != nil {
			al.logger.Errorf("Failed to sync audit log: %v", err)
		}
	}
	al.lastErr = flushErr
}

func (al *Logger) LastWriteError() error {
	al.mu.Lock()
	defer al.mu.Unlock()
	return al.lastErr
}

// FailedWriteCount returns the number of audit events that could not be durably
// written or synced since the logger was created. Audit logging is
// fire-and-forget, so a non-zero (and especially a growing) value is the signal
// to alert on: audit records are being dropped. Safe for concurrent use.
func (al *Logger) FailedWriteCount() int64 {
	return atomic.LoadInt64(&al.failedWrites)
}

func (al *Logger) writeEvent(event *Event) error {
	line, nextHash, err := al.renderEventLine(event)
	if err != nil {
		return err
	}

	if len(line) > maxAuditLogLineSize {
		return fmt.Errorf("audit log event line too large: %d bytes (max %d)", len(line), maxAuditLogLineSize)
	}
	if al.config.RotationEnabled && al.config.MaxFileSize > 0 {
		if info, err := al.file.Stat(); err != nil {
			return fmt.Errorf("failed to stat audit log before write: %w", err)
		} else if info.Size() > 0 && info.Size()+int64(len(line)) > al.config.MaxFileSize {
			if err := al.rotateLocked(); err != nil {
				return err
			}
			// rotateLocked reset the hash chain (al.lastHash) and wrote the
			// new file's chain-continuation record. This event was rendered
			// against the OLD file's anchor, so re-anchor and re-render it
			// against the fresh chain — otherwise the entry carries the
			// previous file's final hash as PrevHash, VerifyLogFile rejects
			// the segment ("previous hash mismatch"; with encryption the GCM
			// AAD no longer matches), and loadLastHash makes the logger fail
			// to reopen after a restart. Hash fields are fixed-width, so the
			// rendered length — and the size decision above — are unchanged.
			line, nextHash, err = al.renderEventLine(event)
			if err != nil {
				return err
			}
		}
	}

	if _, err := al.file.WriteString(line); err != nil {
		return err
	}
	al.lastHash = nextHash
	return nil
}

// renderEventLine anchors event to the current chain anchor (al.lastHash),
// computes the entry hash, and renders/encrypts the on-disk line. Callers
// must hold al.mu (all writeEvent callers do).
func (al *Logger) renderEventLine(event *Event) (string, string, error) {
	var line string
	var nextHash string

	switch al.config.LogFormat {
	case "text":
		line = fmt.Sprintf("[%s] %s %s user=%s action=%s status=%s",
			event.Timestamp.Format(time.RFC3339),
			event.Type,
			event.EventID,
			event.User,
			event.Action,
			event.Status,
		)
		line = strings.ReplaceAll(line, "\r", "\\r")
		line = strings.ReplaceAll(line, "\n", "\\n")
		if event.Query != "" {
			line += fmt.Sprintf(" query=%q", event.Query)
		}
		if event.Error != "" {
			line += fmt.Sprintf(" error=%q", event.Error)
		}
		event.PrevHash = al.lastHash
		nextHash = hashAuditPayload(event.PrevHash, []byte(line))
		event.Hash = nextHash
		if event.PrevHash != "" {
			line += fmt.Sprintf(" prev_hash=%s", event.PrevHash)
		}
		line += fmt.Sprintf(" hash=%s", event.Hash)
		line += "\n"

	default:
		event.PrevHash = al.lastHash
		event.Hash = ""
		data, err := json.Marshal(event)
		if err != nil {
			return "", "", err
		}
		nextHash = hashAuditPayload(event.PrevHash, data)
		event.Hash = nextHash
		data, err = json.Marshal(event)
		if err != nil {
			return "", "", err
		}
		line = string(data) + "\n"
	}

	// Encrypt log line if cipher is configured. Use prevHash as AAD so the
	// GCM authentication binds each entry to its position in the hash chain,
	// preventing a cut-and-paste that swaps entries of the same length.
	if al.cipher != nil {
		nonce := make([]byte, al.cipher.NonceSize())
		if _, nonceErr := rand.Read(nonce); nonceErr != nil {
			return "", "", fmt.Errorf("audit log nonce generation failed: %w", nonceErr)
		}
		aad := []byte(event.PrevHash)
		encrypted := al.cipher.Seal(nonce, nonce, []byte(line), aad)
		line = "ENC:" + base64.StdEncoding.EncodeToString(encrypted) + "\n"
	}

	return line, nextHash, nil
}

func hashAuditPayload(prevHash string, payload []byte) string {
	h := sha256.New()
	_, _ = h.Write([]byte(prevHash))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(payload)
	return hex.EncodeToString(h.Sum(nil))
}

func (al *Logger) maskSensitiveData(event *Event) {
	// Mask sensitive values in Metadata map
	event.Metadata = maskMetadataValuesWithKeys(event.Metadata, al.config.SensitiveFields)

	if event.Query == "" {
		return
	}

	query := event.Query

	// Mask passwords in CREATE/ALTER USER and SET PASSWORD statements
	// Pattern: PASSWORD '...' or PASSWORD "..." or SET PASSWORD FOR <account> = '...'
	query = maskSetPasswordFor(query)
	query = maskPasswordPattern(query, "PASSWORD")
	query = maskPasswordPattern(query, "password")

	// Mask passwords in IDENTIFIED BY and REPLACE clauses
	// Pattern: IDENTIFIED BY '...' or REPLACE '...'
	query = maskPasswordPattern(query, "IDENTIFIED BY")
	query = maskPasswordPattern(query, "identified by")
	query = maskPasswordPattern(query, "REPLACE")
	query = maskPasswordPattern(query, "replace")

	// Mask API keys and tokens
	query = maskPasswordPattern(query, "API_KEY")
	query = maskPasswordPattern(query, "api_key")
	query = maskPasswordPattern(query, "TOKEN")
	query = maskPasswordPattern(query, "token")
	query = maskPasswordPattern(query, "SECRET")
	query = maskPasswordPattern(query, "secret")

	// Mask connection strings with passwords
	// Pattern: password=... or pwd=...
	query = maskKeyValuePair(query, "password")
	query = maskKeyValuePair(query, "pwd")

	event.Query = query
}

// maskSetPasswordFor masks the password literal in `SET PASSWORD FOR <user> = '...'`.
func maskSetPasswordFor(query string) string {
	idx := indexIgnoreCase(query, "SET PASSWORD")
	if idx == -1 {
		return query
	}
	rest := query[idx+len("SET PASSWORD"):]
	forIdx := indexIgnoreCase(rest, "FOR")
	if forIdx == -1 {
		return query
	}
	eqIdx := strings.IndexByte(rest[forIdx:], '=')
	if eqIdx == -1 {
		return query
	}
	pos := idx + len("SET PASSWORD") + forIdx + eqIdx + 1
	for pos < len(query) && (query[pos] == ' ' || query[pos] == '\t') {
		pos++
	}
	if pos >= len(query) || (query[pos] != '\'' && query[pos] != '"') {
		return query
	}
	quote := query[pos]
	start := pos
	pos++
	for pos < len(query) {
		if query[pos] == '\\' && pos+1 < len(query) {
			pos += 2
			continue
		}
		if query[pos] == quote {
			if pos+1 < len(query) && query[pos+1] == quote {
				pos += 2
				continue
			}
			break
		}
		pos++
	}
	if pos < len(query) {
		return query[:start+1] + "***" + query[pos:]
	}
	return query
}

// maskPasswordPattern masks passwords after specific keywords
func maskPasswordPattern(query, keyword string) string {
	result := query
	offset := 0

	for {
		idx := indexIgnoreCase(result[offset:], keyword)
		if idx == -1 {
			break
		}
		idx += offset

		// Find the start of the value (skip whitespace and optional =)
		pos := idx + len(keyword)
		for pos < len(result) && (result[pos] == ' ' || result[pos] == '\t' || result[pos] == '=') {
			pos++
		}

		// Check if value is quoted
		if pos < len(result) && (result[pos] == '\'' || result[pos] == '"') {
			quote := result[pos]
			start := pos
			pos++

			// Find closing quote, skipping backslash-escaped (\', \") and doubled ('', "") quotes.
			for pos < len(result) {
				if result[pos] == '\\' && pos+1 < len(result) {
					pos += 2
					continue
				}
				if result[pos] == quote {
					if pos+1 < len(result) && result[pos+1] == quote {
						pos += 2
						continue
					}
					break
				}
				pos++
			}

			if pos < len(result) {
				// Mask the content between quotes
				result = result[:start+1] + "***" + result[pos:]
			}
		}

		offset = idx + len(keyword)
	}

	return result
}

// maskKeyValuePair masks key=value patterns
func maskKeyValuePair(query, key string) string {
	result := query
	offset := 0

	for {
		// Look for key= or key:= pattern
		pattern := key + "="
		idx := indexIgnoreCase(result[offset:], pattern)
		if idx == -1 {
			// Try with spaces around =
			pattern = key + " = "
			idx = indexIgnoreCase(result[offset:], pattern)
		}
		if idx == -1 {
			break
		}
		idx += offset

		pos := idx + len(pattern)

		// Find end of value (space, comma, or end of string)
		start := pos
		for pos < len(result) && result[pos] != ' ' && result[pos] != ',' && result[pos] != ';' {
			pos++
		}

		if pos > start {
			// Mask the value
			result = result[:start] + "***" + result[pos:]
		}

		offset = idx + len(pattern)
	}

	return result
}

func maskMetadataValuesWithKeys(metadata map[string]interface{}, extraSensitiveKeys []string) map[string]interface{} {
	if metadata == nil {
		return nil
	}
	sensitiveKeys := []string{"password", "secret", "token", "key", "credential", "auth"}
	sensitiveKeys = append(sensitiveKeys, extraSensitiveKeys...)
	masked := make(map[string]interface{}, len(metadata))
	for k, v := range metadata {
		isSensitive := false
		for _, sk := range sensitiveKeys {
			if strings.TrimSpace(sk) == "" {
				continue
			}
			if indexIgnoreCase(k, sk) >= 0 {
				isSensitive = true
				break
			}
		}
		if isSensitive {
			masked[k] = "***MASKED***"
		} else {
			masked[k] = cloneMetadataValue(v)
		}
	}
	return masked
}

func cloneMetadataValue(value interface{}) interface{} {
	switch v := value.(type) {
	case []byte:
		return append([]byte(nil), v...)
	case []string:
		return append([]string(nil), v...)
	case []interface{}:
		cloned := make([]interface{}, len(v))
		for i, item := range v {
			cloned[i] = cloneMetadataValue(item)
		}
		return cloned
	case map[string]interface{}:
		cloned := make(map[string]interface{}, len(v))
		for key, item := range v {
			cloned[key] = cloneMetadataValue(item)
		}
		return cloned
	case map[string]string:
		cloned := make(map[string]string, len(v))
		for key, item := range v {
			cloned[key] = item
		}
		return cloned
	default:
		return v
	}
}

func generateEventID() string {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%d-%d", time.Now().UnixNano(), time.Now().Unix())
	}
	return fmt.Sprintf("%d-%x", time.Now().UnixNano(), b)
}

// LogOption is a functional option for logging
type LogOption func(*Event)

func WithQuery(query string) LogOption {
	return func(e *Event) {
		e.Query = query
	}
}

func WithTable(table string) LogOption {
	return func(e *Event) {
		e.Table = table
	}
}

func WithDatabase(db string) LogOption {
	return func(e *Event) {
		e.Database = db
	}
}

func WithClientIP(ip string) LogOption {
	return func(e *Event) {
		e.ClientIP = ip
	}
}

func WithDuration(d time.Duration) LogOption {
	return func(e *Event) {
		e.Duration = d
	}
}

func WithRowsAffected(n int64) LogOption {
	return func(e *Event) {
		e.RowsAffected = n
	}
}

func WithError(err error) LogOption {
	return func(e *Event) {
		if err != nil {
			e.Error = err.Error()
			e.Status = "ERROR"
		}
	}
}

func WithMetadata(key string, value interface{}) LogOption {
	return func(e *Event) {
		if e.Metadata == nil {
			e.Metadata = make(map[string]interface{})
		}
		e.Metadata[key] = cloneMetadataValue(value)
	}
}

// LogQuery logs a query event
func (al *Logger) LogQuery(user, query string, duration time.Duration, rowsAffected int64, err error) {
	if al.categoryFiltersActive() && !al.config.LogQueries {
		return
	}
	opts := []LogOption{
		WithQuery(query),
		WithDuration(duration),
		WithRowsAffected(rowsAffected),
	}
	if err != nil {
		opts = append(opts, WithError(err))
	}
	al.Log(EventQuery, user, "EXECUTE", opts...)
}

// LogDDL logs a DDL event
func (al *Logger) LogDDL(user, action, query string, err error) {
	if al.categoryFiltersActive() && !al.config.LogDDL {
		return
	}
	opts := []LogOption{WithQuery(query)}
	if err != nil {
		opts = append(opts, WithError(err))
	}
	al.Log(EventDDL, user, action, opts...)
}

// LogAuth logs an authentication event
func (al *Logger) LogAuth(user, action string, success bool, clientIP string, err error) {
	if (!success || err != nil) && al.categoryFiltersActive() && !al.config.LogFailedLogins {
		return
	}
	opts := []LogOption{WithClientIP(clientIP)}
	if !success {
		opts = append(opts, WithError(fmt.Errorf("authentication failed")))
	}
	if err != nil {
		opts = append(opts, WithError(err))
	}
	al.Log(EventAuth, user, action, opts...)
}

// LogConnection logs a connection event
func (al *Logger) LogConnection(clientIP, action string, err error) {
	if al.categoryFiltersActive() && !al.config.LogConnections {
		return
	}
	opts := []LogOption{WithClientIP(clientIP)}
	if err != nil {
		opts = append(opts, WithError(err))
	}
	al.Log(EventConnection, "system", action, opts...)
}

// LogSecurity logs a security event
func (al *Logger) LogSecurity(user, action, clientIP string, metadata map[string]interface{}) {
	opts := []LogOption{WithClientIP(clientIP)}
	for k, v := range metadata {
		opts = append(opts, WithMetadata(k, v))
	}
	al.Log(EventSecurity, user, action, opts...)
}

// Close closes the audit logger
func (al *Logger) Close() error {
	if !al.config.Enabled {
		return nil
	}

	var err error
	al.closeOnce.Do(func() {
		al.closeMu.Lock()
		al.closed = true
		al.closeMu.Unlock()

		close(al.stopChan)
		al.wg.Wait()

		al.mu.Lock()
		defer al.mu.Unlock()

		if al.file != nil {
			if syncErr := al.file.Sync(); syncErr != nil {
				err = errors.Join(err, fmt.Errorf("failed to sync audit log: %w", syncErr))
			}
			if closeErr := al.file.Close(); closeErr != nil {
				err = errors.Join(err, fmt.Errorf("failed to close audit log: %w", closeErr))
			}
		}
		if al.lastErr != nil {
			err = errors.Join(al.lastErr, err)
		}
	})
	return err
}

// Rotate manually rotates the log file
func (al *Logger) Rotate() error {
	al.mu.Lock()
	defer al.mu.Unlock()

	return al.rotateLocked()
}

// AuditChainContinuationAction is the Action of the synthetic first record
// written to a freshly rotated audit log file. The record embeds the previous
// file's final hash (in Metadata for JSON logs and in Query for text logs), so
// every rotated segment starts a fresh hash chain (PrevHash == "") and is
// independently verifiable, while the cross-file chain remains checkable via
// the embedded boundary hash.
const AuditChainContinuationAction = "AUDIT_CHAIN_CONTINUATION"

func (al *Logger) rotateLocked() error {
	if al.file == nil {
		return nil
	}

	if err := al.file.Sync(); err != nil {
		return fmt.Errorf("failed to sync log file for rotation: %w", err)
	}
	if err := al.file.Close(); err != nil {
		return fmt.Errorf("failed to close log file for rotation: %w", err)
	}
	al.file = nil

	timestamp := time.Now().Format("20060102_150405")
	backupName := al.config.LogFile + "." + timestamp
	// A second-resolution stamp collides when the log rotates twice within one
	// wall-clock second (manual Rotate racing auto-rotation, or rapid
	// re-rotation under a small MaxFileSize). os.Rename silently REPLACES an
	// existing destination, which would destroy the earlier rotated segment
	// and invalidate the chain boundary embedded in this segment's
	// continuation record. Disambiguate on collision with sub-second
	// precision; rotations are serialized under al.mu, so Lstat-then-rename
	// is race-free within this process.
	if _, err := os.Lstat(backupName); err == nil {
		nanos := time.Now().Nanosecond()
		for {
			candidate := fmt.Sprintf("%s.%09d", backupName, nanos)
			if _, err := os.Lstat(candidate); err != nil {
				backupName = candidate
				break
			}
			nanos++
		}
	}
	if err := os.Rename(al.config.LogFile, backupName); err != nil {
		// Rename failed — reopen the original file so logging can continue
		_ = al.openLogFile()
		return fmt.Errorf("failed to rename log file: %w", err)
	}
	if err := syncAuditLogParentDir(al.config.LogFile); err != nil {
		_ = al.openLogFile()
		return fmt.Errorf("failed to sync audit log directory after rotation: %w", err)
	}

	// The just-renamed segment is the newest by construction; prune must
	// never select it in this pass (see pruneBackupsLocked).
	al.pruneBackupsLocked(backupName)

	// Reset the hash chain for the new file. Without this the new file's
	// first entry would carry PrevHash from the old file, which both
	// VerifyLogFile and loadLastHash (on reopen after restart) reject — a
	// server whose audit log rotated once would fail to reopen its audit log.
	prevHash := al.lastHash
	al.lastHash = ""

	if err := al.openLogFile(); err != nil {
		return err
	}

	if prevHash != "" {
		continuation := &Event{
			Timestamp: time.Now().UTC(),
			Type:      EventAdmin,
			EventID:   generateEventID(),
			User:      "system",
			Action:    AuditChainContinuationAction,
			Status:    "SUCCESS",
			// Query carries the boundary for the text format, whose line
			// rendering does not include Metadata.
			Query: fmt.Sprintf("previous_file=%s previous_last_hash=%s", backupName, prevHash),
			Metadata: map[string]interface{}{
				"previous_file":      backupName,
				"previous_last_hash": prevHash,
			},
		}
		if err := al.writeEvent(continuation); err != nil {
			return fmt.Errorf("failed to write audit chain continuation record: %w", err)
		}
	}
	return nil
}

// pruneBackupsLocked enforces Config.MaxBackups (count, newest kept) and
// Config.MaxAge (days) on rotated backups named <LogFile>.<timestamp>.
// Pruning is best-effort: failures are logged, never fatal. Caller must hold
// al.mu.
//
// newest is the just-rotated segment named by the live chain continuation.
// Keep it first even if file times tie or the clock moves backwards. Remaining
// backups are ordered by modification time: a recycled same-second filename
// can otherwise make a newer segment look older than its predecessors.
func (al *Logger) pruneBackupsLocked(newest string) {
	prefix := al.config.LogFile + "."
	matches, err := filepath.Glob(prefix + "*")
	if err != nil {
		if al.logger != nil {
			al.logger.Errorf("Failed to list audit log backups: %v", err)
		}
		return
	}

	type backup struct {
		path string
		ts   time.Time
		mt   time.Time
	}
	backups := make([]backup, 0, len(matches))
	for _, m := range matches {
		// Only files whose suffix is a rotation timestamp are our backups.
		// Collision-disambiguated backups carry sub-second precision
		// (<20060102_150405>.<nanoseconds>); older backups use plain seconds.
		suffix := strings.TrimPrefix(m, prefix)
		ts, parseErr := time.ParseInLocation("20060102_150405.000000000", suffix, time.Local)
		if parseErr != nil {
			ts, parseErr = time.ParseInLocation("20060102_150405", suffix, time.Local)
			if parseErr != nil {
				continue
			}
		}
		mt := ts
		if info, lerr := os.Lstat(m); lerr == nil {
			mt = info.ModTime()
		}
		backups = append(backups, backup{path: m, ts: ts, mt: mt})
	}
	// The live predecessor counts toward MaxBackups and is always retained.
	sort.Slice(backups, func(i, j int) bool {
		if (backups[i].path == newest) != (backups[j].path == newest) {
			return backups[i].path == newest
		}
		if !backups[i].mt.Equal(backups[j].mt) {
			return backups[i].mt.After(backups[j].mt)
		}
		if !backups[i].ts.Equal(backups[j].ts) {
			return backups[i].ts.After(backups[j].ts)
		}
		return backups[i].path > backups[j].path
	})

	var cutoff time.Time
	if al.config.MaxAge > 0 {
		cutoff = time.Now().AddDate(0, 0, -al.config.MaxAge)
	}
	for i, b := range backups {
		if b.path == newest {
			continue
		}
		tooMany := al.config.MaxBackups > 0 && i >= al.config.MaxBackups
		tooOld := !cutoff.IsZero() && b.ts.Before(cutoff)
		if !tooMany && !tooOld {
			continue
		}
		if err := os.Remove(b.path); err != nil && !os.IsNotExist(err) {
			if al.logger != nil {
				al.logger.Errorf("Failed to prune audit log backup %s: %v", b.path, err)
			}
		}
	}
}

func syncAuditLogParentDir(path string) error {
	dir := filepath.Dir(path)
	if dir == "" {
		dir = "."
	}
	if err := rejectAuditLogDirSymlinkPathComponents(dir); err != nil {
		return err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("audit log directory must not be a symlink: %s", dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("audit log directory must be a directory: %s", dir)
	}
	file, err := os.Open(dir) // #nosec G304 -- directory path is derived from a validated audit log path and checked against symlink swaps before use.
	if err != nil {
		return err
	}
	defer file.Close()
	openedInfo, err := file.Stat()
	if err != nil {
		return err
	}
	if !openedInfo.IsDir() {
		return fmt.Errorf("audit log directory must be a directory: %s", dir)
	}
	if !os.SameFile(info, openedInfo) {
		return fmt.Errorf("audit log directory changed while syncing: %s", dir)
	}
	return file.Sync()
}
