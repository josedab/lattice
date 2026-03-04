package wasm

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// PluginLanguage represents the source language of a Wasm plugin.
type PluginLanguage string

const (
	// LangRust indicates a plugin written in Rust.
	LangRust PluginLanguage = "rust"
	// LangGo indicates a plugin written in Go (TinyGo).
	LangGo PluginLanguage = "go"
	// LangAssemblyScript indicates a plugin written in AssemblyScript.
	LangAssemblyScript PluginLanguage = "assemblyscript"
	// LangCpp indicates a plugin written in C++.
	LangCpp PluginLanguage = "cpp"
	// LangUnknown indicates a plugin with an unrecognized source language.
	LangUnknown PluginLanguage = "unknown"
)

// PluginCategory represents the category of a Wasm plugin.
type PluginCategory string

const (
	// CategoryAuth represents authentication and authorization plugins.
	CategoryAuth PluginCategory = "auth"
	// CategoryRateLimit represents rate limiting plugins.
	CategoryRateLimit PluginCategory = "rate_limit"
	// CategoryTransform represents request/response transformation plugins.
	CategoryTransform PluginCategory = "transform"
	// CategoryObservability represents logging, tracing, and metrics plugins.
	CategoryObservability PluginCategory = "observability"
	// CategorySecurity represents security-related plugins.
	CategorySecurity PluginCategory = "security"
	// CategoryCustom represents user-defined custom plugins.
	CategoryCustom PluginCategory = "custom"
)

// RegistryEntry represents a plugin in the marketplace registry.
type RegistryEntry struct {
	Name        string            `json:"name"`
	Version     string            `json:"version"`
	Description string            `json:"description"`
	Author      string            `json:"author"`
	License     string            `json:"license"`
	Language    PluginLanguage    `json:"language"`
	Category    PluginCategory    `json:"category"`
	Tags        []string          `json:"tags"`
	Digest      string            `json:"digest"`    // SHA256 of the Wasm binary
	Size        int64             `json:"size"`      // bytes
	Reference   string            `json:"reference"` // OCI reference
	Homepage    string            `json:"homepage,omitempty"`
	Repository  string            `json:"repository,omitempty"`
	Downloads   int64             `json:"downloads"`
	Rating      float64           `json:"rating"`
	Verified    bool              `json:"verified"`
	CreatedAt   time.Time         `json:"created_at"`
	UpdatedAt   time.Time         `json:"updated_at"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// RegistryConfig configures the plugin registry.
type RegistryConfig struct {
	// StoragePath is the local storage directory for cached plugins.
	StoragePath string
	// DefaultRegistry is the default OCI registry URL.
	DefaultRegistry string
	// MaxCacheSize is the maximum cache size in bytes.
	MaxCacheSize int64
	// CacheTTL is how long cached entries remain valid.
	CacheTTL time.Duration
	// AllowUnverified allows loading unverified plugins.
	AllowUnverified bool
}

// DefaultRegistryConfig returns default registry configuration.
func DefaultRegistryConfig() *RegistryConfig {
	return &RegistryConfig{
		StoragePath:     "/var/lib/lattice/plugins",
		DefaultRegistry: "registry.lattice.io",
		MaxCacheSize:    512 * 1024 * 1024, // 512MB
		CacheTTL:        24 * time.Hour,
		AllowUnverified: false,
	}
}

// Registry is the Wasm plugin marketplace registry.
type Registry struct {
	config  *RegistryConfig
	entries sync.Map // "name:version" -> *RegistryEntry
	cache   sync.Map // digest -> *CachedPlugin
	stats   *RegistryStats
	mu      sync.RWMutex
}

// RegistryStats tracks registry statistics.
type RegistryStats struct {
	TotalPlugins   atomic.Int64
	TotalDownloads atomic.Int64
	CacheHits      atomic.Int64
	CacheMisses    atomic.Int64
	CacheSize      atomic.Int64
}

// CachedPlugin holds a cached plugin binary.
type CachedPlugin struct {
	Entry    *RegistryEntry `json:"entry"`
	Data     []byte         `json:"-"`
	CachedAt time.Time      `json:"cached_at"`
}

// NewRegistry creates a new plugin registry.
func NewRegistry(config *RegistryConfig) *Registry {
	if config == nil {
		config = DefaultRegistryConfig()
	}
	return &Registry{
		config: config,
		stats:  &RegistryStats{},
	}
}

// Publish publishes a plugin to the registry.
func (r *Registry) Publish(entry *RegistryEntry, data []byte) error {
	if entry.Name == "" || entry.Version == "" {
		return errors.New("name and version are required")
	}

	// Calculate digest
	h := sha256.Sum256(data)
	entry.Digest = "sha256:" + hex.EncodeToString(h[:])
	entry.Size = int64(len(data))
	entry.Reference = fmt.Sprintf("%s/%s:%s", r.config.DefaultRegistry, entry.Name, entry.Version)

	now := time.Now()
	entry.CreatedAt = now
	entry.UpdatedAt = now

	key := fmt.Sprintf("%s:%s", entry.Name, entry.Version)
	r.entries.Store(key, entry)
	r.stats.TotalPlugins.Add(1)

	// Cache the binary
	r.cache.Store(entry.Digest, &CachedPlugin{
		Entry:    entry,
		Data:     data,
		CachedAt: now,
	})
	r.stats.CacheSize.Add(int64(len(data)))

	return nil
}

// Pull retrieves a plugin from the registry.
func (r *Registry) Pull(name, version string) (*RegistryEntry, []byte, error) {
	key := fmt.Sprintf("%s:%s", name, version)

	v, ok := r.entries.Load(key)
	if !ok {
		r.stats.CacheMisses.Add(1)
		return nil, nil, fmt.Errorf("plugin %s not found", key)
	}

	entry := v.(*RegistryEntry)

	if !r.config.AllowUnverified && !entry.Verified {
		return nil, nil, fmt.Errorf("plugin %s is not verified", key)
	}

	// Increment download count (protected by mutex to avoid race with Search)
	r.mu.Lock()
	entry.Downloads++
	r.mu.Unlock()
	r.stats.TotalDownloads.Add(1)

	// Check cache
	if cached, ok := r.cache.Load(entry.Digest); ok {
		cp := cached.(*CachedPlugin)
		if time.Since(cp.CachedAt) < r.config.CacheTTL {
			r.stats.CacheHits.Add(1)
			return entry, cp.Data, nil
		}
	}

	r.stats.CacheMisses.Add(1)
	return entry, nil, fmt.Errorf("plugin data not cached; fetch from %s", entry.Reference)
}

// Search searches the registry for plugins matching criteria.
func (r *Registry) Search(query *SearchQuery) []*RegistryEntry {
	var results []*RegistryEntry

	r.entries.Range(func(_, value any) bool {
		entry := value.(*RegistryEntry)

		if query.Category != "" && entry.Category != PluginCategory(query.Category) {
			return true
		}

		if query.Language != "" && entry.Language != PluginLanguage(query.Language) {
			return true
		}

		if query.Keyword != "" {
			found := false
			if containsIgnoreCase(entry.Name, query.Keyword) ||
				containsIgnoreCase(entry.Description, query.Keyword) {
				found = true
			}
			for _, tag := range entry.Tags {
				if containsIgnoreCase(tag, query.Keyword) {
					found = true
					break
				}
			}
			if !found {
				return true
			}
		}

		if query.VerifiedOnly && !entry.Verified {
			return true
		}

		results = append(results, entry)
		return true
	})

	// Sort by downloads (popularity) — hold read lock during sort
	// since Downloads may be modified by concurrent Pull calls
	r.mu.RLock()
	sort.Slice(results, func(i, j int) bool {
		return results[i].Downloads > results[j].Downloads
	})
	r.mu.RUnlock()

	if query.Limit > 0 && len(results) > query.Limit {
		results = results[:query.Limit]
	}

	return results
}

// SearchQuery defines search criteria for the registry.
type SearchQuery struct {
	Keyword      string `json:"keyword"`
	Category     string `json:"category"`
	Language     string `json:"language"`
	VerifiedOnly bool   `json:"verified_only"`
	Limit        int    `json:"limit"`
}

// GetEntry returns a specific plugin entry.
func (r *Registry) GetEntry(name, version string) (*RegistryEntry, error) {
	key := fmt.Sprintf("%s:%s", name, version)
	v, ok := r.entries.Load(key)
	if !ok {
		return nil, fmt.Errorf("plugin %s not found", key)
	}
	return v.(*RegistryEntry), nil
}

// ListVersions returns all versions of a plugin.
func (r *Registry) ListVersions(name string) []*RegistryEntry {
	var versions []*RegistryEntry
	prefix := name + ":"

	r.entries.Range(func(key, value any) bool {
		if k := key.(string); len(k) > len(prefix) && k[:len(prefix)] == prefix {
			versions = append(versions, value.(*RegistryEntry))
		}
		return true
	})

	return versions
}

// Delete removes a plugin from the registry.
func (r *Registry) Delete(name, version string) error {
	key := fmt.Sprintf("%s:%s", name, version)
	v, loaded := r.entries.LoadAndDelete(key)
	if !loaded {
		return fmt.Errorf("plugin %s not found", key)
	}

	entry := v.(*RegistryEntry)
	if cached, ok := r.cache.LoadAndDelete(entry.Digest); ok {
		cp := cached.(*CachedPlugin)
		r.stats.CacheSize.Add(-int64(len(cp.Data)))
	}
	r.stats.TotalPlugins.Add(-1)

	return nil
}

// Verify marks a plugin as verified.
func (r *Registry) Verify(name, version string) error {
	key := fmt.Sprintf("%s:%s", name, version)
	v, ok := r.entries.Load(key)
	if !ok {
		return fmt.Errorf("plugin %s not found", key)
	}
	entry := v.(*RegistryEntry)
	entry.Verified = true
	entry.UpdatedAt = time.Now()
	return nil
}

// GetStats returns registry statistics.
func (r *Registry) GetStats() map[string]int64 {
	return map[string]int64{
		"total_plugins":   r.stats.TotalPlugins.Load(),
		"total_downloads": r.stats.TotalDownloads.Load(),
		"cache_hits":      r.stats.CacheHits.Load(),
		"cache_misses":    r.stats.CacheMisses.Load(),
		"cache_size":      r.stats.CacheSize.Load(),
	}
}

// ToJSON serializes a registry entry to JSON.
func (e *RegistryEntry) ToJSON() ([]byte, error) {
	return json.Marshal(e)
}

func containsIgnoreCase(s, substr string) bool {
	sLower := toLower(s)
	subLower := toLower(substr)
	for i := 0; i <= len(sLower)-len(subLower); i++ {
		if sLower[i:i+len(subLower)] == subLower {
			return true
		}
	}
	return false
}

func toLower(s string) string {
	b := make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		b[i] = c
	}
	return string(b)
}

// CatalogEntry represents a community catalog entry.
type CatalogEntry struct {
	Plugin     *RegistryEntry  `json:"plugin"`
	Reviews    []PluginReview  `json:"reviews"`
	UsageGuide string          `json:"usage_guide"`
	Examples   []PluginExample `json:"examples"`
}

// PluginReview is a community review of a plugin.
type PluginReview struct {
	Author    string    `json:"author"`
	Rating    float64   `json:"rating"`
	Comment   string    `json:"comment"`
	CreatedAt time.Time `json:"created_at"`
}

// PluginExample is a usage example for a plugin.
type PluginExample struct {
	Title       string            `json:"title"`
	Description string            `json:"description"`
	Config      map[string]string `json:"config"`
	Language    PluginLanguage    `json:"language"`
}

// Catalog manages the community plugin catalog.
type Catalog struct {
	registry *Registry
	entries  sync.Map // pluginName -> *CatalogEntry
}

// NewCatalog creates a new community catalog.
func NewCatalog(registry *Registry) *Catalog {
	return &Catalog{registry: registry}
}

// AddReview adds a review to a plugin.
func (c *Catalog) AddReview(pluginName string, review PluginReview) error {
	review.CreatedAt = time.Now()

	v, _ := c.entries.LoadOrStore(pluginName, &CatalogEntry{
		Reviews: make([]PluginReview, 0),
	})
	entry := v.(*CatalogEntry)
	entry.Reviews = append(entry.Reviews, review)

	// Update average rating in registry
	var totalRating float64
	for _, r := range entry.Reviews {
		totalRating += r.Rating
	}
	avgRating := totalRating / float64(len(entry.Reviews))

	// Update all versions
	versions := c.registry.ListVersions(pluginName)
	for _, ver := range versions {
		ver.Rating = avgRating
	}

	return nil
}

// GetCatalogEntry returns the catalog entry for a plugin.
func (c *Catalog) GetCatalogEntry(pluginName string) (*CatalogEntry, error) {
	v, ok := c.entries.Load(pluginName)
	if !ok {
		return nil, fmt.Errorf("catalog entry for %s not found", pluginName)
	}
	return v.(*CatalogEntry), nil
}
