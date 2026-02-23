package devmode

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/lattice-proxy/lattice/internal/observability"
	"github.com/lattice-proxy/lattice/pkg/types"
)

// Mode represents the developer mode operation.
type Mode int

const (
	ModePassthrough Mode = iota // Normal operation
	ModeRecord                  // Record all traffic
	ModeReplay                  // Replay from recordings
	ModeMock                    // Use mock responses
)

// String returns the string representation of the mode.
func (m Mode) String() string {
	switch m {
	case ModePassthrough:
		return "passthrough"
	case ModeRecord:
		return "record"
	case ModeReplay:
		return "replay"
	case ModeMock:
		return "mock"
	default:
		return "unknown"
	}
}

// Recorder records HTTP request/response pairs for later replay.
type Recorder struct {
	mode       Mode
	recordings map[string]*Recording
	mocks      map[string]*MockResponse
	storage    Storage
	config     *RecorderConfig
	mu         sync.RWMutex
	stats      RecorderStats
	logger     *observability.Logger
}

// RecorderConfig configures the recorder.
type RecorderConfig struct {
	// StoragePath is the directory for storing recordings.
	StoragePath string

	// Mode is the initial operation mode.
	Mode Mode

	// MaxRecordings limits stored recordings.
	MaxRecordings int

	// IncludeHeaders specifies which headers to record.
	IncludeHeaders []string

	// ExcludeHeaders specifies headers to omit.
	ExcludeHeaders []string

	// IncludePaths limits recording to matching paths.
	IncludePaths []string

	// ExcludePaths skips recording for matching paths.
	ExcludePaths []string

	// CompressRecordings enables gzip compression.
	CompressRecordings bool

	// MatchingStrategy for replay lookups.
	MatchingStrategy MatchingStrategy
}

// MatchingStrategy defines how to match requests to recordings.
type MatchingStrategy int

const (
	MatchExact      MatchingStrategy = iota // Exact URL + method + body match
	MatchURL                                // URL + method only
	MatchPathPrefix                         // Path prefix + method
	MatchFuzzy                              // Best effort matching
)

// Recording represents a recorded request/response pair.
type Recording struct {
	ID        string            `json:"id"`
	Request   RecordedRequest   `json:"request"`
	Response  RecordedResponse  `json:"response"`
	Timestamp time.Time         `json:"timestamp"`
	Duration  time.Duration     `json:"duration"`
	Metadata  map[string]string `json:"metadata,omitempty"`
}

// RecordedRequest represents a recorded HTTP request.
type RecordedRequest struct {
	Method   string              `json:"method"`
	URL      string              `json:"url"`
	Path     string              `json:"path"`
	Query    string              `json:"query,omitempty"`
	Headers  map[string][]string `json:"headers,omitempty"`
	Body     []byte              `json:"body,omitempty"`
	BodyHash string              `json:"body_hash,omitempty"`
}

// RecordedResponse represents a recorded HTTP response.
type RecordedResponse struct {
	StatusCode int                 `json:"status_code"`
	Headers    map[string][]string `json:"headers,omitempty"`
	Body       []byte              `json:"body,omitempty"`
	BodySize   int64               `json:"body_size"`
}

// MockResponse defines a mock response for a pattern.
type MockResponse struct {
	Pattern    string            `json:"pattern"`
	Method     string            `json:"method,omitempty"`
	StatusCode int               `json:"status_code"`
	Headers    map[string]string `json:"headers,omitempty"`
	Body       []byte            `json:"body,omitempty"`
	Delay      time.Duration     `json:"delay,omitempty"`
	Enabled    bool              `json:"enabled"`
}

// RecorderStats tracks recording statistics.
type RecorderStats struct {
	TotalRecordings int64
	TotalReplays    int64
	TotalMocks      int64
	CacheHits       int64
	CacheMisses     int64
	RecordingBytes  int64
}

// Storage interface for persisting recordings.
type Storage interface {
	Save(id string, recording *Recording) error
	Load(id string) (*Recording, error)
	Delete(id string) error
	List() ([]string, error)
	LoadAll() ([]*Recording, error)
}

// FileStorage implements Storage using the filesystem.
type FileStorage struct {
	path     string
	compress bool
}

// NewFileStorage creates a new file-based storage.
func NewFileStorage(path string, compress bool) (*FileStorage, error) {
	if err := os.MkdirAll(path, 0755); err != nil {
		return nil, fmt.Errorf("creating storage directory: %w", err)
	}
	return &FileStorage{path: path, compress: compress}, nil
}

// Save persists a recording to disk.
func (s *FileStorage) Save(id string, recording *Recording) error {
	data, err := json.MarshalIndent(recording, "", "  ")
	if err != nil {
		return fmt.Errorf("marshaling recording: %w", err)
	}

	filename := filepath.Join(s.path, id+".json")
	if s.compress {
		filename += ".gz"
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		if _, err := gz.Write(data); err != nil {
			return err
		}
		if err := gz.Close(); err != nil {
			return err
		}
		data = buf.Bytes()
	}

	return os.WriteFile(filename, data, 0644)
}

// Load retrieves a recording from disk.
func (s *FileStorage) Load(id string) (*Recording, error) {
	filename := filepath.Join(s.path, id+".json")
	if s.compress {
		filename += ".gz"
	}

	data, err := os.ReadFile(filename)
	if err != nil {
		return nil, err
	}

	if s.compress {
		gz, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return nil, err
		}
		defer gz.Close()
		data, err = io.ReadAll(io.LimitReader(gz, 50*1024*1024)) // 50MB limit for decompressed data
		if err != nil {
			return nil, err
		}
	}

	var recording Recording
	if err := json.Unmarshal(data, &recording); err != nil {
		return nil, err
	}

	return &recording, nil
}

// Delete removes a recording from disk.
func (s *FileStorage) Delete(id string) error {
	filename := filepath.Join(s.path, id+".json")
	if s.compress {
		filename += ".gz"
	}
	return os.Remove(filename)
}

// List returns all recording IDs.
func (s *FileStorage) List() ([]string, error) {
	entries, err := os.ReadDir(s.path)
	if err != nil {
		return nil, err
	}

	var ids []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if strings.HasSuffix(name, ".json.gz") {
			ids = append(ids, strings.TrimSuffix(name, ".json.gz"))
		} else if strings.HasSuffix(name, ".json") {
			ids = append(ids, strings.TrimSuffix(name, ".json"))
		}
	}

	return ids, nil
}

// LoadAll loads all recordings.
func (s *FileStorage) LoadAll() ([]*Recording, error) {
	ids, err := s.List()
	if err != nil {
		return nil, err
	}

	recordings := make([]*Recording, 0, len(ids))
	for _, id := range ids {
		r, err := s.Load(id)
		if err != nil {
			continue
		}
		recordings = append(recordings, r)
	}

	return recordings, nil
}

// DefaultRecorderConfig returns default configuration.
func DefaultRecorderConfig() *RecorderConfig {
	return &RecorderConfig{
		StoragePath:        ".lattice/recordings",
		Mode:               ModePassthrough,
		MaxRecordings:      10000,
		ExcludeHeaders:     []string{"Authorization", "Cookie", "Set-Cookie"},
		CompressRecordings: true,
		MatchingStrategy:   MatchURL,
	}
}

// NewRecorder creates a new recorder.
func NewRecorder(config *RecorderConfig) (*Recorder, error) {
	return NewRecorderWithLogger(config, nil)
}

// NewRecorderWithLogger creates a new recorder with a specific logger.
func NewRecorderWithLogger(config *RecorderConfig, logger *observability.Logger) (*Recorder, error) {
	if config == nil {
		config = DefaultRecorderConfig()
	}

	if logger == nil {
		logger = observability.NewLogger(observability.LevelInfo)
	}

	storage, err := NewFileStorage(config.StoragePath, config.CompressRecordings)
	if err != nil {
		return nil, fmt.Errorf("creating storage: %w", err)
	}

	r := &Recorder{
		mode:       config.Mode,
		recordings: make(map[string]*Recording),
		mocks:      make(map[string]*MockResponse),
		storage:    storage,
		config:     config,
		logger:     logger,
	}

	// Load existing recordings
	if err := r.loadRecordings(); err != nil {
		// Non-fatal, just log
		r.logger.Warn("failed to load recordings", map[string]any{
			"error": err.Error(),
		})
	}

	return r, nil
}

// loadRecordings loads recordings from storage into memory.
func (r *Recorder) loadRecordings() error {
	recordings, err := r.storage.LoadAll()
	if err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	for _, rec := range recordings {
		r.recordings[rec.ID] = rec
	}

	return nil
}

// SetMode changes the operation mode.
func (r *Recorder) SetMode(mode Mode) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.mode = mode
}

// GetMode returns the current mode.
func (r *Recorder) GetMode() Mode {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.mode
}

// Record records a request/response pair.
func (r *Recorder) Record(req *http.Request, resp *http.Response, duration time.Duration) error {
	if !r.shouldRecord(req) {
		return nil
	}

	recording, err := r.createRecording(req, resp, duration)
	if err != nil {
		return fmt.Errorf("creating recording: %w", err)
	}

	r.mu.Lock()
	r.recordings[recording.ID] = recording
	r.stats.TotalRecordings++
	r.stats.RecordingBytes += int64(len(recording.Request.Body) + len(recording.Response.Body))
	r.mu.Unlock()

	// Persist to storage
	if err := r.storage.Save(recording.ID, recording); err != nil {
		return fmt.Errorf("saving recording: %w", err)
	}

	return nil
}

// shouldRecord checks if a request should be recorded.
func (r *Recorder) shouldRecord(req *http.Request) bool {
	path := req.URL.Path

	// Check exclude patterns
	for _, pattern := range r.config.ExcludePaths {
		if matchPath(path, pattern) {
			return false
		}
	}

	// Check include patterns (if specified)
	if len(r.config.IncludePaths) > 0 {
		matched := false
		for _, pattern := range r.config.IncludePaths {
			if matchPath(path, pattern) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	return true
}

// createRecording creates a Recording from request/response.
func (r *Recorder) createRecording(req *http.Request, resp *http.Response, duration time.Duration) (*Recording, error) {
	// Read request body
	var reqBody []byte
	if req.Body != nil {
		var err error
		reqBody, err = io.ReadAll(io.LimitReader(req.Body, 10*1024*1024)) // 10MB limit
		if err != nil {
			return nil, fmt.Errorf("reading request body: %w", err)
		}
		req.Body = io.NopCloser(bytes.NewReader(reqBody))
	}

	// Read response body
	var respBody []byte
	if resp != nil && resp.Body != nil {
		var err error
		respBody, err = io.ReadAll(io.LimitReader(resp.Body, 10*1024*1024)) // 10MB limit
		if err != nil {
			return nil, fmt.Errorf("reading response body: %w", err)
		}
		resp.Body = io.NopCloser(bytes.NewReader(respBody))
	}

	// Generate ID based on request
	id := r.generateID(req, reqBody)

	recording := &Recording{
		ID:        id,
		Timestamp: time.Now(),
		Duration:  duration,
		Request: RecordedRequest{
			Method:   req.Method,
			URL:      req.URL.String(),
			Path:     req.URL.Path,
			Query:    req.URL.RawQuery,
			Headers:  r.filterHeaders(req.Header),
			Body:     reqBody,
			BodyHash: hashBytes(reqBody),
		},
	}

	if resp != nil {
		recording.Response = RecordedResponse{
			StatusCode: resp.StatusCode,
			Headers:    r.filterHeaders(resp.Header),
			Body:       respBody,
			BodySize:   int64(len(respBody)),
		}
	}

	return recording, nil
}

// generateID creates a unique ID for a request.
func (r *Recorder) generateID(req *http.Request, body []byte) string {
	h := sha256.New()
	h.Write([]byte(req.Method))
	h.Write([]byte(req.URL.String()))
	h.Write(body)
	hash := hex.EncodeToString(h.Sum(nil))
	return hash[:16]
}

// filterHeaders filters headers based on configuration.
func (r *Recorder) filterHeaders(headers http.Header) map[string][]string {
	result := make(map[string][]string)

	for name, values := range headers {
		// Check exclude list
		excluded := false
		for _, ex := range r.config.ExcludeHeaders {
			if strings.EqualFold(name, ex) {
				excluded = true
				break
			}
		}
		if excluded {
			continue
		}

		// Check include list (if specified)
		if len(r.config.IncludeHeaders) > 0 {
			included := false
			for _, inc := range r.config.IncludeHeaders {
				if strings.EqualFold(name, inc) {
					included = true
					break
				}
			}
			if !included {
				continue
			}
		}

		result[name] = values
	}

	return result
}

// Replay finds and returns a recorded response for a request.
func (r *Recorder) Replay(req *http.Request) (*http.Response, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	recording := r.findRecording(req)
	if recording == nil {
		r.mu.RUnlock()
		r.mu.Lock()
		r.stats.CacheMisses++
		r.mu.Unlock()
		r.mu.RLock()
		return nil, false
	}

	resp := &http.Response{
		StatusCode: recording.Response.StatusCode,
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader(recording.Response.Body)),
	}

	for k, v := range recording.Response.Headers {
		resp.Header[k] = v
	}

	// Add replay headers
	resp.Header.Set("X-Lattice-Replay", "true")
	resp.Header.Set("X-Lattice-Recording-ID", recording.ID)

	r.mu.RUnlock()
	r.mu.Lock()
	r.stats.TotalReplays++
	r.stats.CacheHits++
	r.mu.Unlock()
	r.mu.RLock()

	return resp, true
}

// findRecording finds a matching recording for a request.
func (r *Recorder) findRecording(req *http.Request) *Recording {
	switch r.config.MatchingStrategy {
	case MatchExact:
		return r.findExactMatch(req)
	case MatchURL:
		return r.findURLMatch(req)
	case MatchPathPrefix:
		return r.findPathPrefixMatch(req)
	case MatchFuzzy:
		return r.findFuzzyMatch(req)
	default:
		return r.findURLMatch(req)
	}
}

func (r *Recorder) findExactMatch(req *http.Request) *Recording {
	body, _ := io.ReadAll(io.LimitReader(req.Body, 10*1024*1024)) // 10MB limit
	req.Body = io.NopCloser(bytes.NewReader(body))

	for _, rec := range r.recordings {
		if rec.Request.Method == req.Method &&
			rec.Request.URL == req.URL.String() &&
			rec.Request.BodyHash == hashBytes(body) {
			return rec
		}
	}
	return nil
}

func (r *Recorder) findURLMatch(req *http.Request) *Recording {
	for _, rec := range r.recordings {
		if rec.Request.Method == req.Method &&
			rec.Request.URL == req.URL.String() {
			return rec
		}
	}
	return nil
}

func (r *Recorder) findPathPrefixMatch(req *http.Request) *Recording {
	var best *Recording
	bestLen := 0

	for _, rec := range r.recordings {
		if rec.Request.Method != req.Method {
			continue
		}
		if strings.HasPrefix(req.URL.Path, rec.Request.Path) {
			if len(rec.Request.Path) > bestLen {
				best = rec
				bestLen = len(rec.Request.Path)
			}
		}
	}
	return best
}

func (r *Recorder) findFuzzyMatch(req *http.Request) *Recording {
	// Try strategies in order
	if rec := r.findExactMatch(req); rec != nil {
		return rec
	}
	if rec := r.findURLMatch(req); rec != nil {
		return rec
	}
	return r.findPathPrefixMatch(req)
}

// AddMock adds a mock response.
func (r *Recorder) AddMock(mock *MockResponse) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.mocks[mock.Pattern] = mock
}

// RemoveMock removes a mock response.
func (r *Recorder) RemoveMock(pattern string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.mocks, pattern)
}

// GetMock finds a mock response for a request.
func (r *Recorder) GetMock(req *http.Request) (*http.Response, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	for pattern, mock := range r.mocks {
		if !mock.Enabled {
			continue
		}
		if mock.Method != "" && mock.Method != req.Method {
			continue
		}
		if matchPath(req.URL.Path, pattern) {
			// Apply delay if configured
			if mock.Delay > 0 {
				time.Sleep(mock.Delay)
			}

			resp := &http.Response{
				StatusCode: mock.StatusCode,
				Header:     make(http.Header),
				Body:       io.NopCloser(bytes.NewReader(mock.Body)),
			}

			for k, v := range mock.Headers {
				resp.Header.Set(k, v)
			}
			resp.Header.Set("X-Lattice-Mock", "true")

			r.mu.RUnlock()
			r.mu.Lock()
			r.stats.TotalMocks++
			r.mu.Unlock()
			r.mu.RLock()

			return resp, true
		}
	}

	return nil, false
}

// ListRecordings returns all recordings.
func (r *Recorder) ListRecordings() []*Recording {
	r.mu.RLock()
	defer r.mu.RUnlock()

	recordings := make([]*Recording, 0, len(r.recordings))
	for _, rec := range r.recordings {
		recordings = append(recordings, rec)
	}

	// Sort by timestamp
	sort.Slice(recordings, func(i, j int) bool {
		return recordings[i].Timestamp.After(recordings[j].Timestamp)
	})

	return recordings
}

// GetRecording returns a specific recording.
func (r *Recorder) GetRecording(id string) (*Recording, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	rec, ok := r.recordings[id]
	return rec, ok
}

// DeleteRecording removes a recording.
func (r *Recorder) DeleteRecording(id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.recordings, id)
	return r.storage.Delete(id)
}

// ClearRecordings removes all recordings.
func (r *Recorder) ClearRecordings() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	for id := range r.recordings {
		r.storage.Delete(id)
	}
	r.recordings = make(map[string]*Recording)

	return nil
}

// GetStats returns recorder statistics.
func (r *Recorder) GetStats() RecorderStats {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.stats
}

// CreateFilter creates a filter for the recorder.
func (r *Recorder) CreateFilter() types.Filter {
	return &RecorderFilter{recorder: r}
}

// RecorderFilter implements types.Filter.
type RecorderFilter struct {
	recorder *Recorder
}

// Name returns the filter name.
func (f *RecorderFilter) Name() string {
	return "devmode"
}

// OnRequest handles requests based on mode.
func (f *RecorderFilter) OnRequest(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	mode := f.recorder.GetMode()

	switch mode {
	case ModeReplay:
		// Try to replay
		if resp, found := f.recorder.Replay(reqCtx.Request); found {
			reqCtx.Response = resp
			return types.FilterStop
		}
		// Fall through to passthrough if not found

	case ModeMock:
		// Check mocks first
		if resp, found := f.recorder.GetMock(reqCtx.Request); found {
			reqCtx.Response = resp
			return types.FilterStop
		}
		// Fall through to passthrough if not found
	}

	return types.FilterContinue
}

// OnResponse handles responses based on mode.
func (f *RecorderFilter) OnResponse(_ context.Context, reqCtx *types.RequestContext) types.FilterStatus {
	mode := f.recorder.GetMode()

	if mode == ModeRecord && reqCtx.Response != nil {
		// Record the request/response pair
		duration := time.Since(reqCtx.StartTime)
		if err := f.recorder.Record(reqCtx.Request, reqCtx.Response, duration); err != nil {
			// Log error but don't fail
			f.recorder.logger.Error("failed to record request/response", map[string]any{
				"error": err.Error(),
				"path":  reqCtx.Request.URL.Path,
			})
		}
	}

	return types.FilterContinue
}

// Helper functions
func matchPath(path, pattern string) bool {
	if strings.HasSuffix(pattern, "*") {
		prefix := strings.TrimSuffix(pattern, "*")
		return strings.HasPrefix(path, prefix)
	}
	return path == pattern
}

func hashBytes(data []byte) string {
	if len(data) == 0 {
		return ""
	}
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}
