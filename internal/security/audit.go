package security

import (
	"bytes"
	"compress/gzip"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// AuditEventType represents the type of audit event.
type AuditEventType string

const (
	// Authentication events
	AuditEventAuthSuccess  AuditEventType = "auth.success"
	AuditEventAuthFailure  AuditEventType = "auth.failure"
	AuditEventAuthLogout   AuditEventType = "auth.logout"
	AuditEventTokenIssued  AuditEventType = "auth.token_issued"
	AuditEventTokenRevoked AuditEventType = "auth.token_revoked"

	// Authorization events
	AuditEventAuthzAllow   AuditEventType = "authz.allow"
	AuditEventAuthzDeny    AuditEventType = "authz.deny"
	AuditEventPolicyChange AuditEventType = "authz.policy_change"

	// Security events
	AuditEventWAFBlock       AuditEventType = "security.waf_block"
	AuditEventRateLimit      AuditEventType = "security.rate_limit"
	AuditEventAnomalous      AuditEventType = "security.anomalous"
	AuditEventThreatDetected AuditEventType = "security.threat_detected"

	// Data events
	AuditEventDataAccess AuditEventType = "data.access"
	AuditEventDataModify AuditEventType = "data.modify"
	AuditEventDataDelete AuditEventType = "data.delete"
	AuditEventDataExport AuditEventType = "data.export"

	// System events
	AuditEventConfigChange AuditEventType = "system.config_change"
	AuditEventStartup      AuditEventType = "system.startup"
	AuditEventShutdown     AuditEventType = "system.shutdown"
	AuditEventHealthCheck  AuditEventType = "system.health_check"

	// Admin events
	AuditEventAdminAction AuditEventType = "admin.action"
	AuditEventUserCreate  AuditEventType = "admin.user_create"
	AuditEventUserModify  AuditEventType = "admin.user_modify"
	AuditEventUserDelete  AuditEventType = "admin.user_delete"
	AuditEventRoleAssign  AuditEventType = "admin.role_assign"
)

// AuditSeverity represents the severity level of an audit event.
type AuditSeverity string

const (
	SeverityInfo     AuditSeverity = "info"
	SeverityLow      AuditSeverity = "low"
	SeverityMedium   AuditSeverity = "medium"
	SeverityHigh     AuditSeverity = "high"
	SeverityCritical AuditSeverity = "critical"
)

// StructuredAuditEntry represents a comprehensive audit log entry.
type StructuredAuditEntry struct {
	// Core fields
	ID        string         `json:"id"`
	Timestamp time.Time      `json:"timestamp"`
	EventType AuditEventType `json:"event_type"`
	Severity  AuditSeverity  `json:"severity"`
	Version   string         `json:"version"` // Schema version

	// Actor information
	Actor *AuditActor `json:"actor,omitempty"`

	// Target information
	Target *AuditTarget `json:"target,omitempty"`

	// Request information
	Request *AuditRequest `json:"request,omitempty"`

	// Response information
	Response *AuditResponse `json:"response,omitempty"`

	// Outcome
	Outcome *AuditOutcome `json:"outcome"`

	// Context
	Context *AuditContext `json:"context,omitempty"`

	// Security chain
	PreviousHash string `json:"previous_hash,omitempty"` // For tamper detection
	Hash         string `json:"hash,omitempty"`
	Signature    string `json:"signature,omitempty"` // HMAC signature

	// Metadata
	Tags     []string               `json:"tags,omitempty"`
	Metadata map[string]interface{} `json:"metadata,omitempty"`
}

// AuditActor represents who performed the action.
type AuditActor struct {
	ID            string            `json:"id,omitempty"`
	Type          string            `json:"type"` // user, service, system
	Name          string            `json:"name,omitempty"`
	SPIFFEID      string            `json:"spiffe_id,omitempty"`
	ServiceName   string            `json:"service_name,omitempty"`
	Namespace     string            `json:"namespace,omitempty"`
	IPAddress     string            `json:"ip_address,omitempty"`
	UserAgent     string            `json:"user_agent,omitempty"`
	SessionID     string            `json:"session_id,omitempty"`
	Authenticated bool              `json:"authenticated"`
	AuthMethod    string            `json:"auth_method,omitempty"`
	Roles         []string          `json:"roles,omitempty"`
	Groups        []string          `json:"groups,omitempty"`
	Attributes    map[string]string `json:"attributes,omitempty"`
}

// AuditTarget represents what was acted upon.
type AuditTarget struct {
	ID         string            `json:"id,omitempty"`
	Type       string            `json:"type"` // resource, service, user, policy
	Name       string            `json:"name,omitempty"`
	Path       string            `json:"path,omitempty"`
	Namespace  string            `json:"namespace,omitempty"`
	Owner      string            `json:"owner,omitempty"`
	Labels     map[string]string `json:"labels,omitempty"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

// AuditRequest represents the request details.
type AuditRequest struct {
	ID          string              `json:"id,omitempty"`
	Method      string              `json:"method,omitempty"`
	Path        string              `json:"path,omitempty"`
	Query       map[string][]string `json:"query,omitempty"`
	Headers     map[string]string   `json:"headers,omitempty"` // Filtered headers
	BodySize    int64               `json:"body_size,omitempty"`
	ContentType string              `json:"content_type,omitempty"`
	Protocol    string              `json:"protocol,omitempty"`
	TLS         bool                `json:"tls"`
	TraceID     string              `json:"trace_id,omitempty"`
	SpanID      string              `json:"span_id,omitempty"`
}

// AuditResponse represents the response details.
type AuditResponse struct {
	StatusCode  int    `json:"status_code,omitempty"`
	BodySize    int64  `json:"body_size,omitempty"`
	ContentType string `json:"content_type,omitempty"`
	Duration    int64  `json:"duration_ms,omitempty"`
}

// AuditOutcome represents the result of the action.
type AuditOutcome struct {
	Status   string `json:"status"` // success, failure, error
	Reason   string `json:"reason,omitempty"`
	PolicyID string `json:"policy_id,omitempty"`
	RuleID   string `json:"rule_id,omitempty"`
	Error    string `json:"error,omitempty"`
}

// AuditContext provides additional context.
type AuditContext struct {
	Environment string            `json:"environment,omitempty"`
	Cluster     string            `json:"cluster,omitempty"`
	Node        string            `json:"node,omitempty"`
	Region      string            `json:"region,omitempty"`
	Datacenter  string            `json:"datacenter,omitempty"`
	Version     string            `json:"version,omitempty"`
	Correlation map[string]string `json:"correlation,omitempty"`
}

// StructuredAuditLogger provides comprehensive audit logging.
type StructuredAuditLogger struct {
	config       *StructuredAuditConfig
	buffer       []*StructuredAuditEntry
	bufferMu     sync.Mutex
	lastHash     string
	lastHashMu   sync.RWMutex
	sinks        []AuditSink
	stats        *AuditLoggerStats
	stopCh       chan struct{}
	doneCh       chan struct{}
	signingKey   []byte
	entryCounter atomic.Int64
}

// StructuredAuditConfig configures the structured audit logger.
type StructuredAuditConfig struct {
	// Buffer settings
	BufferSize    int
	FlushInterval time.Duration

	// Tamper protection
	EnableChaining bool   // Hash chain for tamper detection
	EnableSigning  bool   // HMAC signing
	SigningKey     string // Key for HMAC

	// Filtering
	IncludeEventTypes []AuditEventType
	ExcludeEventTypes []AuditEventType
	MinSeverity       AuditSeverity

	// Field filtering
	ExcludeHeaders []string // Headers to exclude from logging
	MaskFields     []string // Fields to mask (e.g., password)

	// Context
	Environment string
	Cluster     string
	Node        string
}

// AuditLoggerStats tracks audit logger statistics.
type AuditLoggerStats struct {
	EventsLogged  atomic.Int64
	EventsDropped atomic.Int64
	FlushCount    atomic.Int64
	FlushErrors   atomic.Int64
	SinkErrors    atomic.Int64
	BytesWritten  atomic.Int64
}

// AuditSink represents a destination for audit logs.
type AuditSink interface {
	Name() string
	Write(entries []*StructuredAuditEntry) error
	Close() error
}

// NewStructuredAuditLogger creates a new structured audit logger.
func NewStructuredAuditLogger(config *StructuredAuditConfig) *StructuredAuditLogger {
	if config == nil {
		config = &StructuredAuditConfig{
			BufferSize:     1000,
			FlushInterval:  5 * time.Second,
			EnableChaining: true,
			EnableSigning:  false,
			MinSeverity:    SeverityInfo,
			ExcludeHeaders: []string{"Authorization", "Cookie", "X-API-Key"},
		}
	}

	logger := &StructuredAuditLogger{
		config: config,
		buffer: make([]*StructuredAuditEntry, 0, config.BufferSize),
		sinks:  make([]AuditSink, 0),
		stats:  &AuditLoggerStats{},
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}

	if config.EnableSigning && config.SigningKey != "" {
		logger.signingKey = []byte(config.SigningKey)
	}

	// Start background flusher
	go logger.flushLoop()

	return logger
}

// AddSink adds an audit sink.
func (l *StructuredAuditLogger) AddSink(sink AuditSink) {
	l.bufferMu.Lock()
	defer l.bufferMu.Unlock()
	l.sinks = append(l.sinks, sink)
}

// Log logs an audit entry (implements AuditLogger interface).
func (l *StructuredAuditLogger) Log(entry *AuditEntry) {
	// Convert to structured entry
	structured := &StructuredAuditEntry{
		ID:        entry.ID,
		Timestamp: entry.Timestamp,
		EventType: AuditEventType(entry.EventType),
		Severity:  SeverityInfo,
		Version:   "1.0",
		Outcome: &AuditOutcome{
			Status: entry.Action,
			Reason: entry.Reason,
		},
	}

	if entry.Source != nil {
		structured.Actor = &AuditActor{
			SPIFFEID:      entry.Source.SPIFFEID,
			ServiceName:   entry.Source.ServiceName,
			Namespace:     entry.Source.Namespace,
			Authenticated: true,
		}
	}

	if entry.Method != "" || entry.Path != "" {
		structured.Request = &AuditRequest{
			Method: entry.Method,
			Path:   entry.Path,
		}
	}

	if entry.SourceIP != "" {
		if structured.Actor == nil {
			structured.Actor = &AuditActor{}
		}
		structured.Actor.IPAddress = entry.SourceIP
	}

	structured.Target = &AuditTarget{
		Name: entry.Destination,
	}

	structured.Metadata = entry.Metadata

	l.LogStructured(structured)
}

// Query queries recent audit entries from the in-memory buffer.
func (l *StructuredAuditLogger) Query(filter *AuditFilter) []*AuditEntry {
	l.bufferMu.Lock()
	snapshot := make([]*StructuredAuditEntry, len(l.buffer))
	copy(snapshot, l.buffer)
	l.bufferMu.Unlock()

	var results []*AuditEntry
	for _, se := range snapshot {
		var sourceIP, method, path, userAgent string
		if se.Actor != nil {
			sourceIP = se.Actor.IPAddress
			userAgent = se.Actor.UserAgent
		}
		if se.Request != nil {
			method = se.Request.Method
			path = se.Request.Path
		}

		entry := &AuditEntry{
			ID:        se.ID,
			Timestamp: se.Timestamp,
			EventType: string(se.EventType),
			SourceIP:  sourceIP,
			Method:    method,
			Path:      path,
			UserAgent: userAgent,
			Hash:      se.Hash,
		}

		if se.Outcome != nil {
			entry.Action = se.Outcome.Status
			entry.Reason = se.Outcome.Reason
		}

		// Apply time filters
		if !filter.StartTime.IsZero() && entry.Timestamp.Before(filter.StartTime) {
			continue
		}
		if !filter.EndTime.IsZero() && entry.Timestamp.After(filter.EndTime) {
			continue
		}

		results = append(results, entry)
	}

	// Apply pagination
	if filter.Offset > 0 && filter.Offset < len(results) {
		results = results[filter.Offset:]
	} else if filter.Offset >= len(results) {
		return nil
	}
	if filter.Limit > 0 && filter.Limit < len(results) {
		results = results[:filter.Limit]
	}

	return results
}

// LogStructured logs a structured audit entry.
func (l *StructuredAuditLogger) LogStructured(entry *StructuredAuditEntry) {
	// Apply filtering
	if !l.shouldLog(entry) {
		l.stats.EventsDropped.Add(1)
		return
	}

	// Generate ID if not set
	if entry.ID == "" {
		entry.ID = generateStructuredAuditID(l.entryCounter.Add(1))
	}

	// Set timestamp if not set
	if entry.Timestamp.IsZero() {
		entry.Timestamp = time.Now().UTC()
	}

	// Set version
	entry.Version = "1.0"

	// Add context
	if l.config.Environment != "" || l.config.Cluster != "" {
		if entry.Context == nil {
			entry.Context = &AuditContext{}
		}
		if l.config.Environment != "" {
			entry.Context.Environment = l.config.Environment
		}
		if l.config.Cluster != "" {
			entry.Context.Cluster = l.config.Cluster
		}
		if l.config.Node != "" {
			entry.Context.Node = l.config.Node
		}
	}

	// Filter sensitive headers
	if entry.Request != nil && entry.Request.Headers != nil {
		entry.Request.Headers = l.filterHeaders(entry.Request.Headers)
	}

	// Hash chaining for tamper detection
	if l.config.EnableChaining {
		l.lastHashMu.Lock()
		entry.PreviousHash = l.lastHash
		entry.Hash = l.computeHash(entry)
		l.lastHash = entry.Hash
		l.lastHashMu.Unlock()
	}

	// Sign the entry
	if l.config.EnableSigning && len(l.signingKey) > 0 {
		entry.Signature = l.signEntry(entry)
	}

	// Add to buffer
	l.bufferMu.Lock()
	l.buffer = append(l.buffer, entry)
	shouldFlush := len(l.buffer) >= l.config.BufferSize
	l.bufferMu.Unlock()

	l.stats.EventsLogged.Add(1)

	// Flush if buffer is full
	if shouldFlush {
		l.flush()
	}
}

func (l *StructuredAuditLogger) shouldLog(entry *StructuredAuditEntry) bool {
	// Check event type inclusion
	if len(l.config.IncludeEventTypes) > 0 {
		found := false
		for _, et := range l.config.IncludeEventTypes {
			if et == entry.EventType {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}

	// Check event type exclusion
	for _, et := range l.config.ExcludeEventTypes {
		if et == entry.EventType {
			return false
		}
	}

	// Check minimum severity
	if l.config.MinSeverity != "" {
		entryLevel := severityLevel(entry.Severity)
		minLevel := severityLevel(l.config.MinSeverity)
		if entryLevel < minLevel {
			return false
		}
	}

	return true
}

func severityLevel(s AuditSeverity) int {
	switch s {
	case SeverityInfo:
		return 0
	case SeverityLow:
		return 1
	case SeverityMedium:
		return 2
	case SeverityHigh:
		return 3
	case SeverityCritical:
		return 4
	default:
		return 0
	}
}

func (l *StructuredAuditLogger) filterHeaders(headers map[string]string) map[string]string {
	filtered := make(map[string]string)
	for k, v := range headers {
		shouldExclude := false
		for _, excluded := range l.config.ExcludeHeaders {
			if strings.EqualFold(k, excluded) {
				shouldExclude = true
				break
			}
		}
		if shouldExclude {
			filtered[k] = "[REDACTED]"
		} else {
			filtered[k] = v
		}
	}
	return filtered
}

func (l *StructuredAuditLogger) computeHash(entry *StructuredAuditEntry) string {
	h := sha256.New()
	h.Write([]byte(entry.PreviousHash))
	h.Write([]byte(entry.ID))
	h.Write([]byte(entry.Timestamp.Format(time.RFC3339Nano)))
	h.Write([]byte(entry.EventType))

	if entry.Actor != nil {
		h.Write([]byte(entry.Actor.ID))
		h.Write([]byte(entry.Actor.IPAddress))
	}

	if entry.Target != nil {
		h.Write([]byte(entry.Target.ID))
		h.Write([]byte(entry.Target.Path))
	}

	if entry.Outcome != nil {
		h.Write([]byte(entry.Outcome.Status))
	}

	return hex.EncodeToString(h.Sum(nil))
}

func (l *StructuredAuditLogger) signEntry(entry *StructuredAuditEntry) string {
	mac := hmac.New(sha256.New, l.signingKey)
	mac.Write([]byte(entry.Hash))
	return hex.EncodeToString(mac.Sum(nil))
}

// VerifyChain verifies the hash chain of audit entries.
func (l *StructuredAuditLogger) VerifyChain(entries []*StructuredAuditEntry) (bool, int, error) {
	for i, entry := range entries {
		// Verify hash
		expectedHash := l.computeHashForVerification(entry)
		if entry.Hash != expectedHash {
			return false, i, fmt.Errorf("hash mismatch at entry %d: expected %s, got %s", i, expectedHash, entry.Hash)
		}

		// Verify chain
		if i > 0 && entry.PreviousHash != entries[i-1].Hash {
			return false, i, fmt.Errorf("chain broken at entry %d: expected previous hash %s, got %s", i, entries[i-1].Hash, entry.PreviousHash)
		}

		// Verify signature if present
		if entry.Signature != "" && len(l.signingKey) > 0 {
			expectedSig := l.signEntry(entry)
			if entry.Signature != expectedSig {
				return false, i, fmt.Errorf("signature mismatch at entry %d", i)
			}
		}
	}

	return true, -1, nil
}

func (l *StructuredAuditLogger) computeHashForVerification(entry *StructuredAuditEntry) string {
	h := sha256.New()
	h.Write([]byte(entry.PreviousHash))
	h.Write([]byte(entry.ID))
	h.Write([]byte(entry.Timestamp.Format(time.RFC3339Nano)))
	h.Write([]byte(entry.EventType))

	if entry.Actor != nil {
		h.Write([]byte(entry.Actor.ID))
		h.Write([]byte(entry.Actor.IPAddress))
	}

	if entry.Target != nil {
		h.Write([]byte(entry.Target.ID))
		h.Write([]byte(entry.Target.Path))
	}

	if entry.Outcome != nil {
		h.Write([]byte(entry.Outcome.Status))
	}

	return hex.EncodeToString(h.Sum(nil))
}

func (l *StructuredAuditLogger) flushLoop() {
	defer close(l.doneCh)

	ticker := time.NewTicker(l.config.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			l.flush()
		case <-l.stopCh:
			l.flush() // Final flush
			return
		}
	}
}

func (l *StructuredAuditLogger) flush() {
	l.bufferMu.Lock()
	if len(l.buffer) == 0 {
		l.bufferMu.Unlock()
		return
	}

	entries := l.buffer
	l.buffer = make([]*StructuredAuditEntry, 0, l.config.BufferSize)
	l.bufferMu.Unlock()

	l.stats.FlushCount.Add(1)

	// Write to all sinks
	for _, sink := range l.sinks {
		if err := sink.Write(entries); err != nil {
			l.stats.SinkErrors.Add(1)
			l.stats.FlushErrors.Add(1)
		}
	}
}

// Stop stops the audit logger.
func (l *StructuredAuditLogger) Stop() {
	close(l.stopCh)
	<-l.doneCh

	// Close all sinks
	for _, sink := range l.sinks {
		sink.Close()
	}
}

// GetStats returns audit logger statistics.
func (l *StructuredAuditLogger) GetStats() map[string]int64 {
	return map[string]int64{
		"events_logged":  l.stats.EventsLogged.Load(),
		"events_dropped": l.stats.EventsDropped.Load(),
		"flush_count":    l.stats.FlushCount.Load(),
		"flush_errors":   l.stats.FlushErrors.Load(),
		"sink_errors":    l.stats.SinkErrors.Load(),
		"bytes_written":  l.stats.BytesWritten.Load(),
	}
}

// FileSink writes audit logs to files with rotation.
type FileSink struct {
	config       *FileSinkConfig
	currentFile  *os.File
	mu           sync.Mutex
	bytesWritten int64
}

// FileSinkConfig configures the file sink.
type FileSinkConfig struct {
	Path       string
	MaxSize    int64 // Max file size before rotation
	MaxAge     time.Duration
	MaxBackups int
	Compress   bool
	JSON       bool
}

// NewFileSink creates a new file sink.
func NewFileSink(config *FileSinkConfig) (*FileSink, error) {
	if config.MaxSize == 0 {
		config.MaxSize = 100 * 1024 * 1024 // 100MB default
	}
	if config.MaxBackups == 0 {
		config.MaxBackups = 5
	}

	sink := &FileSink{
		config: config,
	}

	if err := sink.openFile(); err != nil {
		return nil, err
	}

	return sink, nil
}

func (s *FileSink) openFile() error {
	dir := filepath.Dir(s.config.Path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("creating directory: %w", err)
	}

	file, err := os.OpenFile(s.config.Path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("opening file: %w", err)
	}

	s.currentFile = file
	return nil
}

// Name returns the sink name.
func (s *FileSink) Name() string {
	return "file:" + s.config.Path
}

// Write writes entries to the file.
func (s *FileSink) Write(entries []*StructuredAuditEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Check if rotation needed
	if s.bytesWritten >= s.config.MaxSize {
		if err := s.rotate(); err != nil {
			return fmt.Errorf("rotating file: %w", err)
		}
	}

	var buf bytes.Buffer
	for _, entry := range entries {
		if s.config.JSON {
			data, err := json.Marshal(entry)
			if err != nil {
				continue
			}
			buf.Write(data)
			buf.WriteByte('\n')
		} else {
			buf.WriteString(formatAuditEntry(entry))
			buf.WriteByte('\n')
		}
	}

	n, err := s.currentFile.Write(buf.Bytes())
	if err != nil {
		return fmt.Errorf("writing to file: %w", err)
	}

	s.bytesWritten += int64(n)
	return nil
}

func (s *FileSink) rotate() error {
	if s.currentFile != nil {
		s.currentFile.Close()
	}

	// Rename current file with timestamp
	timestamp := time.Now().Format("20060102-150405")
	rotatedPath := fmt.Sprintf("%s.%s", s.config.Path, timestamp)
	if err := os.Rename(s.config.Path, rotatedPath); err != nil && !os.IsNotExist(err) {
		return err
	}

	// Compress if enabled
	if s.config.Compress {
		go s.compressFile(rotatedPath)
	}

	// Clean old backups
	s.cleanOldBackups()

	// Open new file
	s.bytesWritten = 0
	return s.openFile()
}

func (s *FileSink) compressFile(path string) {
	in, err := os.Open(path)
	if err != nil {
		return
	}
	defer in.Close()

	out, err := os.Create(path + ".gz")
	if err != nil {
		return
	}
	defer out.Close()

	gz := gzip.NewWriter(out)
	if _, err := io.Copy(gz, in); err != nil {
		return
	}
	gz.Close()

	os.Remove(path) // Remove uncompressed file
}

func (s *FileSink) cleanOldBackups() {
	dir := filepath.Dir(s.config.Path)
	base := filepath.Base(s.config.Path)

	files, err := os.ReadDir(dir)
	if err != nil {
		return
	}

	var backups []os.DirEntry
	for _, f := range files {
		if strings.HasPrefix(f.Name(), base+".") && f.Name() != base {
			backups = append(backups, f)
		}
	}

	// Sort by modification time (oldest first)
	sort.Slice(backups, func(i, j int) bool {
		infoI, _ := backups[i].Info()
		infoJ, _ := backups[j].Info()
		if infoI == nil || infoJ == nil {
			return false
		}
		return infoI.ModTime().Before(infoJ.ModTime())
	})

	// Remove old backups
	for len(backups) > s.config.MaxBackups {
		toRemove := filepath.Join(dir, backups[0].Name())
		os.Remove(toRemove)
		backups = backups[1:]
	}
}

// Close closes the file sink.
func (s *FileSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.currentFile != nil {
		return s.currentFile.Close()
	}
	return nil
}

// HTTPSink sends audit logs to an HTTP endpoint.
type HTTPSink struct {
	config *HTTPSinkConfig
	client *http.Client
}

// HTTPSinkConfig configures the HTTP sink.
type HTTPSinkConfig struct {
	URL            string
	Method         string
	Headers        map[string]string
	Timeout        time.Duration
	RetryCount     int
	RetryDelay     time.Duration
	BatchSize      int
	Compress       bool
	Authentication *HTTPSinkAuth
}

// HTTPSinkAuth configures authentication for HTTP sink.
type HTTPSinkAuth struct {
	Type     string // basic, bearer, api_key
	Username string
	Password string
	Token    string
	Header   string // For api_key type
}

// NewHTTPSink creates a new HTTP sink.
func NewHTTPSink(config *HTTPSinkConfig) *HTTPSink {
	if config.Method == "" {
		config.Method = http.MethodPost
	}
	if config.Timeout == 0 {
		config.Timeout = 30 * time.Second
	}
	if config.RetryCount == 0 {
		config.RetryCount = 3
	}
	if config.RetryDelay == 0 {
		config.RetryDelay = time.Second
	}
	if config.BatchSize == 0 {
		config.BatchSize = 100
	}

	return &HTTPSink{
		config: config,
		client: &http.Client{Timeout: config.Timeout},
	}
}

// Name returns the sink name.
func (s *HTTPSink) Name() string {
	return "http:" + s.config.URL
}

// Write writes entries to the HTTP endpoint.
func (s *HTTPSink) Write(entries []*StructuredAuditEntry) error {
	// Batch entries
	for i := 0; i < len(entries); i += s.config.BatchSize {
		end := i + s.config.BatchSize
		if end > len(entries) {
			end = len(entries)
		}
		batch := entries[i:end]

		if err := s.sendBatch(batch); err != nil {
			return err
		}
	}
	return nil
}

func (s *HTTPSink) sendBatch(entries []*StructuredAuditEntry) error {
	data, err := json.Marshal(entries)
	if err != nil {
		return fmt.Errorf("marshaling entries: %w", err)
	}

	var body io.Reader = bytes.NewReader(data)

	// Compress if enabled
	if s.config.Compress {
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		if _, err := gz.Write(data); err != nil {
			return fmt.Errorf("compressing data: %w", err)
		}
		gz.Close()
		body = &buf
	}

	// Create request
	req, err := http.NewRequest(s.config.Method, s.config.URL, body)
	if err != nil {
		return fmt.Errorf("creating request: %w", err)
	}

	// Set headers
	req.Header.Set("Content-Type", "application/json")
	if s.config.Compress {
		req.Header.Set("Content-Encoding", "gzip")
	}
	for k, v := range s.config.Headers {
		req.Header.Set(k, v)
	}

	// Set authentication
	if s.config.Authentication != nil {
		s.setAuth(req)
	}

	// Retry logic
	var lastErr error
	for attempt := 0; attempt <= s.config.RetryCount; attempt++ {
		resp, err := s.client.Do(req)
		if err != nil {
			lastErr = err
			time.Sleep(s.config.RetryDelay)
			continue
		}

		resp.Body.Close()

		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return nil
		}

		lastErr = fmt.Errorf("HTTP %d", resp.StatusCode)
		if resp.StatusCode >= 400 && resp.StatusCode < 500 {
			// Client error, don't retry
			return lastErr
		}

		time.Sleep(s.config.RetryDelay)
	}

	return fmt.Errorf("failed after %d retries: %w", s.config.RetryCount, lastErr)
}

func (s *HTTPSink) setAuth(req *http.Request) {
	auth := s.config.Authentication
	switch auth.Type {
	case "basic":
		req.SetBasicAuth(auth.Username, auth.Password)
	case "bearer":
		req.Header.Set("Authorization", "Bearer "+auth.Token)
	case "api_key":
		if auth.Header != "" {
			req.Header.Set(auth.Header, auth.Token)
		} else {
			req.Header.Set("X-API-Key", auth.Token)
		}
	}
}

// Close closes the HTTP sink.
func (s *HTTPSink) Close() error {
	return nil
}

// SyslogSink sends audit logs to syslog.
type SyslogSink struct {
	config *SyslogSinkConfig
}

// SyslogSinkConfig configures the syslog sink.
type SyslogSinkConfig struct {
	Network  string // udp, tcp
	Address  string
	Tag      string
	Facility int
}

// NewSyslogSink creates a new syslog sink.
func NewSyslogSink(config *SyslogSinkConfig) *SyslogSink {
	if config.Network == "" {
		config.Network = "udp"
	}
	if config.Tag == "" {
		config.Tag = "lattice"
	}
	if config.Facility == 0 {
		config.Facility = 16 // local0
	}

	return &SyslogSink{
		config: config,
	}
}

// Name returns the sink name.
func (s *SyslogSink) Name() string {
	return "syslog:" + s.config.Address
}

// Write writes entries to syslog via network connection.
func (s *SyslogSink) Write(entries []*StructuredAuditEntry) error {
	conn, err := net.Dial(s.config.Network, s.config.Address)
	if err != nil {
		return fmt.Errorf("connecting to syslog: %w", err)
	}
	defer conn.Close()

	for _, entry := range entries {
		data, err := json.Marshal(entry)
		if err != nil {
			continue
		}
		// RFC 5424 structured data format: <priority>tag: message
		priority := s.config.Facility*8 + syslogSeverity(entry.Severity)
		msg := fmt.Sprintf("<%d>%s: %s\n", priority, s.config.Tag, string(data))
		if _, err := conn.Write([]byte(msg)); err != nil {
			return fmt.Errorf("writing to syslog: %w", err)
		}
	}
	return nil
}

func syslogSeverity(severity AuditSeverity) int {
	switch severity {
	case SeverityCritical:
		return 2 // critical
	case SeverityHigh:
		return 3 // error
	case SeverityMedium:
		return 4 // warning
	case SeverityLow:
		return 5 // notice
	default:
		return 6 // informational
	}
}

// Close closes the syslog sink.
func (s *SyslogSink) Close() error {
	return nil
}

// AuditQuery represents an audit log query.
type AuditQuery struct {
	StartTime   time.Time
	EndTime     time.Time
	EventTypes  []AuditEventType
	Severities  []AuditSeverity
	ActorIDs    []string
	ActorIPs    []string
	TargetIDs   []string
	TargetPaths []string
	Status      []string
	SearchText  string
	Limit       int
	Offset      int
	SortBy      string // timestamp, severity, event_type
	SortOrder   string // asc, desc
}

// AuditQueryResult represents query results.
type AuditQueryResult struct {
	Entries   []*StructuredAuditEntry `json:"entries"`
	Total     int                     `json:"total"`
	Limit     int                     `json:"limit"`
	Offset    int                     `json:"offset"`
	HasMore   bool                    `json:"has_more"`
	QueryTime time.Duration           `json:"query_time"`
}

// AuditAnalytics provides audit log analytics.
type AuditAnalytics struct {
	entries []StructuredAuditEntry
	mu      sync.RWMutex
}

// AuditSummary represents an audit summary.
type AuditSummary struct {
	TotalEvents      int64                    `json:"total_events"`
	EventsByType     map[AuditEventType]int64 `json:"events_by_type"`
	EventsBySeverity map[AuditSeverity]int64  `json:"events_by_severity"`
	EventsByStatus   map[string]int64         `json:"events_by_status"`
	TopActors        []ActorActivity          `json:"top_actors"`
	TopTargets       []TargetActivity         `json:"top_targets"`
	Timeline         []TimelineEntry          `json:"timeline"`
	Period           TimePeriod               `json:"period"`
}

// ActorActivity represents actor activity summary.
type ActorActivity struct {
	ActorID    string `json:"actor_id"`
	ActorType  string `json:"actor_type"`
	EventCount int64  `json:"event_count"`
	DenyCount  int64  `json:"deny_count"`
}

// TargetActivity represents target activity summary.
type TargetActivity struct {
	TargetPath string `json:"target_path"`
	EventCount int64  `json:"event_count"`
}

// TimelineEntry represents a point in the timeline.
type TimelineEntry struct {
	Timestamp  time.Time `json:"timestamp"`
	EventCount int64     `json:"event_count"`
	DenyCount  int64     `json:"deny_count"`
}

// TimePeriod represents a time period.
type TimePeriod struct {
	Start    time.Time `json:"start"`
	End      time.Time `json:"end"`
	Duration string    `json:"duration"`
}

// Helper functions
func generateStructuredAuditID(counter int64) string {
	h := sha256.New()
	h.Write([]byte(time.Now().Format(time.RFC3339Nano)))
	h.Write([]byte(fmt.Sprintf("%d", counter)))
	return hex.EncodeToString(h.Sum(nil))[:16]
}

func formatAuditEntry(entry *StructuredAuditEntry) string {
	var parts []string

	parts = append(parts, entry.Timestamp.Format(time.RFC3339))
	parts = append(parts, string(entry.Severity))
	parts = append(parts, string(entry.EventType))

	if entry.Actor != nil {
		actor := entry.Actor.ID
		if actor == "" {
			actor = entry.Actor.ServiceName
		}
		if actor == "" {
			actor = entry.Actor.IPAddress
		}
		parts = append(parts, "actor="+actor)
	}

	if entry.Target != nil {
		target := entry.Target.Path
		if target == "" {
			target = entry.Target.Name
		}
		parts = append(parts, "target="+target)
	}

	if entry.Outcome != nil {
		parts = append(parts, "status="+entry.Outcome.Status)
		if entry.Outcome.Reason != "" {
			parts = append(parts, "reason="+entry.Outcome.Reason)
		}
	}

	return strings.Join(parts, " ")
}

// BuildAuditEntry creates a structured audit entry from common inputs.
func BuildAuditEntry(
	eventType AuditEventType,
	severity AuditSeverity,
	actor *AuditActor,
	target *AuditTarget,
	req *http.Request,
	outcome *AuditOutcome,
) *StructuredAuditEntry {
	entry := &StructuredAuditEntry{
		Timestamp: time.Now().UTC(),
		EventType: eventType,
		Severity:  severity,
		Actor:     actor,
		Target:    target,
		Outcome:   outcome,
	}

	if req != nil {
		entry.Request = &AuditRequest{
			Method:   req.Method,
			Path:     req.URL.Path,
			Query:    req.URL.Query(),
			Headers:  make(map[string]string),
			Protocol: req.Proto,
			TLS:      req.TLS != nil,
		}

		// Copy headers (will be filtered by logger)
		for k, v := range req.Header {
			if len(v) > 0 {
				entry.Request.Headers[k] = v[0]
			}
		}

		// Extract trace ID if present
		if traceID := req.Header.Get("X-Trace-ID"); traceID != "" {
			entry.Request.TraceID = traceID
		}
		if spanID := req.Header.Get("X-Span-ID"); spanID != "" {
			entry.Request.SpanID = spanID
		}
	}

	return entry
}
