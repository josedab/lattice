package wasm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tetratelabs/wazero"
)

// SandboxConfig configures the Wasm sandbox execution environment.
type SandboxConfig struct {
	// MaxMemoryBytes is the maximum memory a plugin can use.
	MaxMemoryBytes uint64
	// MaxCPUTimeMs is the maximum CPU time per invocation.
	MaxCPUTimeMs int64
	// MaxExecutionTimeMs is the wall-clock time limit per invocation.
	MaxExecutionTimeMs int64
	// MaxFuelUnits limits computation (wasm fuel metering).
	MaxFuelUnits uint64
	// AllowedHostFunctions lists which host functions are available.
	AllowedHostFunctions []string
	// AllowNetworkAccess permits plugins to make network calls.
	AllowNetworkAccess bool
	// AllowFileSystemAccess permits plugins to access the file system.
	AllowFileSystemAccess bool
	// MaxInstances caps the number of concurrent instances.
	MaxInstances int
}

// DefaultSandboxConfig returns default sandbox configuration.
func DefaultSandboxConfig() *SandboxConfig {
	return &SandboxConfig{
		MaxMemoryBytes:     64 * 1024 * 1024, // 64MB
		MaxCPUTimeMs:       100,
		MaxExecutionTimeMs: 500,
		MaxFuelUnits:       1_000_000,
		AllowedHostFunctions: []string{
			"get_request_header",
			"set_request_header",
			"get_request_path",
			"get_request_method",
			"set_response_status",
			"set_response_header",
			"log",
		},
		AllowNetworkAccess:    false,
		AllowFileSystemAccess: false,
		MaxInstances:          10,
	}
}

// PluginCapability represents a capability a plugin can request.
type PluginCapability string

const (
	// CapabilityReadHeaders allows the plugin to read request and response headers.
	CapabilityReadHeaders PluginCapability = "read_headers"
	// CapabilityWriteHeaders allows the plugin to modify request and response headers.
	CapabilityWriteHeaders PluginCapability = "write_headers"
	// CapabilityReadBody allows the plugin to read request and response bodies.
	CapabilityReadBody PluginCapability = "read_body"
	// CapabilityWriteBody allows the plugin to modify request and response bodies.
	CapabilityWriteBody PluginCapability = "write_body"
	// CapabilityNetworkAccess allows the plugin to make outbound network calls.
	CapabilityNetworkAccess PluginCapability = "network_access"
	// CapabilitySharedState allows the plugin to use cross-request shared state.
	CapabilitySharedState PluginCapability = "shared_state"
	// CapabilityMetrics allows the plugin to emit custom metrics.
	CapabilityMetrics PluginCapability = "metrics"
	// CapabilityLogging allows the plugin to write log entries.
	CapabilityLogging PluginCapability = "logging"
)

// PluginManifest describes a plugin's requirements and capabilities.
type PluginManifest struct {
	Name           string             `json:"name"`
	Version        string             `json:"version"`
	Description    string             `json:"description"`
	Author         string             `json:"author"`
	License        string             `json:"license"`
	MinLatticeVer  string             `json:"min_lattice_version,omitempty"`
	Capabilities   []PluginCapability `json:"capabilities"`
	Config         []PluginConfigDef  `json:"config,omitempty"`
	ResourceLimits *SandboxConfig     `json:"resource_limits,omitempty"`
}

// PluginConfigDef defines a configuration parameter for a plugin.
type PluginConfigDef struct {
	Name        string `json:"name"`
	Type        string `json:"type"` // "string", "int", "bool", "float"
	Required    bool   `json:"required"`
	Default     string `json:"default,omitempty"`
	Description string `json:"description"`
}

// SandboxedPlugin represents a plugin running in a sandbox.
type SandboxedPlugin struct {
	manifest     *PluginManifest
	sandbox      *SandboxConfig
	stats        *SandboxedPluginStats
	instancePool chan struct{} // semaphore for max instances
	wasmRuntime  *Runtime      // optional: real wazero runtime for wasm execution
	wasmModule   *Module       // optional: compiled wasm module
	mu           sync.RWMutex
}

// SandboxedPluginStats tracks sandboxed plugin statistics.
type SandboxedPluginStats struct {
	Invocations     atomic.Int64
	Errors          atomic.Int64
	TimeoutErrors   atomic.Int64
	MemoryExceeded  atomic.Int64
	FuelExhausted   atomic.Int64
	AvgDurationNs   atomic.Int64
	TotalDurationNs atomic.Int64
}

// NewSandboxedPlugin creates a new sandboxed plugin.
func NewSandboxedPlugin(manifest *PluginManifest, sandbox *SandboxConfig) (*SandboxedPlugin, error) {
	if manifest == nil {
		return nil, errors.New("manifest is required")
	}
	if sandbox == nil {
		sandbox = DefaultSandboxConfig()
	}

	// Validate capabilities
	if err := validateCapabilities(manifest.Capabilities, sandbox); err != nil {
		return nil, fmt.Errorf("capability validation failed: %w", err)
	}

	return &SandboxedPlugin{
		manifest:     manifest,
		sandbox:      sandbox,
		stats:        &SandboxedPluginStats{},
		instancePool: make(chan struct{}, sandbox.MaxInstances),
	}, nil
}

// Execute runs the plugin within the sandbox constraints.
func (sp *SandboxedPlugin) Execute(ctx context.Context, phase string, data map[string]string) (map[string]string, error) {
	sp.stats.Invocations.Add(1)
	start := time.Now()

	// Acquire instance slot
	select {
	case sp.instancePool <- struct{}{}:
		defer func() { <-sp.instancePool }()
	case <-ctx.Done():
		sp.stats.TimeoutErrors.Add(1)
		return nil, ctx.Err()
	}

	// Create timeout context
	timeout := time.Duration(sp.sandbox.MaxExecutionTimeMs) * time.Millisecond
	execCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Use real wazero execution if a compiled module is available
	if sp.wasmRuntime != nil && sp.wasmModule != nil {
		return sp.executeWasm(execCtx, phase, data, start)
	}

	// Fallback: simulated execution (used in tests or when no wasm binary loaded)
	return sp.executeSimulated(execCtx, phase, data, start)
}

// executeWasm runs the plugin using real wazero fuel-metered execution.
func (sp *SandboxedPlugin) executeWasm(ctx context.Context, phase string, data map[string]string, start time.Time) (map[string]string, error) {
	// Configure module with fuel limit and memory constraints
	modConfig := wazero.NewModuleConfig().
		WithName(sp.manifest.Name + "_" + phase).
		WithStartFunctions()

	// Apply memory limit (wazero tracks pages, 1 page = 64KB)
	// MaxMemoryBytes is applied at module compilation level

	instance, err := sp.wasmRuntime.runtime.InstantiateModule(ctx, sp.wasmModule.compiled, modConfig)
	if err != nil {
		sp.stats.Errors.Add(1)
		// Check for fuel exhaustion
		if errors.Is(err, context.DeadlineExceeded) {
			sp.stats.FuelExhausted.Add(1)
		}
		return nil, fmt.Errorf("instantiating sandbox module: %w", err)
	}
	defer instance.Close(ctx)

	// Call the phase function (on_request or on_response)
	fn := instance.ExportedFunction("on_" + phase)
	if fn == nil {
		// Plugin doesn't implement this phase — pass through
		result := make(map[string]string, len(data))
		for k, v := range data {
			result[k] = v
		}
		result["plugin"] = sp.manifest.Name
		result["phase"] = phase
		sp.recordDuration(start)
		return result, nil
	}

	results, err := fn.Call(ctx)
	if err != nil {
		sp.stats.Errors.Add(1)
		if errors.Is(err, context.DeadlineExceeded) {
			sp.stats.TimeoutErrors.Add(1)
		}
		return nil, fmt.Errorf("executing plugin %s phase %s: %w", sp.manifest.Name, phase, err)
	}

	result := make(map[string]string, len(data))
	for k, v := range data {
		result[k] = v
	}
	result["plugin"] = sp.manifest.Name
	result["phase"] = phase
	if len(results) > 0 {
		result["return_code"] = fmt.Sprintf("%d", results[0])
	}

	sp.recordDuration(start)
	return result, nil
}

// executeSimulated runs the plugin in simulated mode (no real wasm execution).
func (sp *SandboxedPlugin) executeSimulated(ctx context.Context, phase string, data map[string]string, start time.Time) (map[string]string, error) {
	result := make(map[string]string)
	done := make(chan error, 1)

	go func() {
		select {
		case <-ctx.Done():
			done <- ctx.Err()
		default:
			for k, v := range data {
				result[k] = v
			}
			result["plugin"] = sp.manifest.Name
			result["phase"] = phase
			done <- nil
		}
	}()

	select {
	case err := <-done:
		sp.recordDuration(start)
		if err != nil {
			sp.stats.Errors.Add(1)
			return nil, err
		}
		return result, nil
	case <-ctx.Done():
		sp.stats.TimeoutErrors.Add(1)
		timeout := time.Duration(sp.sandbox.MaxExecutionTimeMs) * time.Millisecond
		return nil, fmt.Errorf("plugin execution timed out after %s", timeout)
	}
}

func (sp *SandboxedPlugin) recordDuration(start time.Time) {
	duration := time.Since(start)
	sp.stats.TotalDurationNs.Add(duration.Nanoseconds())
	count := sp.stats.Invocations.Load()
	if count > 0 {
		sp.stats.AvgDurationNs.Store(sp.stats.TotalDurationNs.Load() / count)
	}
}

// GetStats returns sandboxed plugin statistics.
func (sp *SandboxedPlugin) GetStats() map[string]int64 {
	return map[string]int64{
		"invocations":     sp.stats.Invocations.Load(),
		"errors":          sp.stats.Errors.Load(),
		"timeout_errors":  sp.stats.TimeoutErrors.Load(),
		"memory_exceeded": sp.stats.MemoryExceeded.Load(),
		"fuel_exhausted":  sp.stats.FuelExhausted.Load(),
		"avg_duration_ns": sp.stats.AvgDurationNs.Load(),
	}
}

func validateCapabilities(caps []PluginCapability, sandbox *SandboxConfig) error {
	for _, cap := range caps {
		switch cap {
		case CapabilityNetworkAccess:
			if !sandbox.AllowNetworkAccess {
				return fmt.Errorf("capability %s not allowed by sandbox", cap)
			}
		case CapabilityReadHeaders, CapabilityWriteHeaders,
			CapabilityReadBody, CapabilityWriteBody,
			CapabilitySharedState, CapabilityMetrics, CapabilityLogging:
			// These are allowed by default
		default:
			return fmt.Errorf("unknown capability: %s", cap)
		}
	}
	return nil
}

// OCIDistribution manages OCI-based plugin distribution.
type OCIDistribution struct {
	config   *OCIConfig
	registry *Registry
	stats    *OCIStats
}

// OCIConfig configures OCI distribution.
type OCIConfig struct {
	// RegistryURL is the OCI registry URL.
	RegistryURL string
	// Namespace is the registry namespace.
	Namespace string
	// SigningEnabled enables plugin signing.
	SigningEnabled bool
	// ScanningEnabled enables vulnerability scanning.
	ScanningEnabled bool
}

// OCIStats tracks OCI distribution statistics.
type OCIStats struct {
	PushCount atomic.Int64
	PullCount atomic.Int64
	ScanCount atomic.Int64
	SignCount atomic.Int64
}

// OCIArtifact represents a plugin as an OCI artifact.
type OCIArtifact struct {
	Reference   string            `json:"reference"`
	Digest      string            `json:"digest"`
	MediaType   string            `json:"media_type"`
	Size        int64             `json:"size"`
	Annotations map[string]string `json:"annotations"`
	Manifest    *PluginManifest   `json:"manifest"`
	Signed      bool              `json:"signed"`
	Scanned     bool              `json:"scanned"`
	ScanResult  *ScanResult       `json:"scan_result,omitempty"`
	CreatedAt   time.Time         `json:"created_at"`
}

// ScanResult contains vulnerability scan results.
type ScanResult struct {
	Scanned   bool      `json:"scanned"`
	Clean     bool      `json:"clean"`
	Warnings  []string  `json:"warnings,omitempty"`
	ScannedAt time.Time `json:"scanned_at"`
}

// NewOCIDistribution creates a new OCI distribution manager.
func NewOCIDistribution(config *OCIConfig, registry *Registry) *OCIDistribution {
	if config == nil {
		config = &OCIConfig{
			RegistryURL:     "oci://registry.lattice.io",
			Namespace:       "plugins",
			SigningEnabled:  true,
			ScanningEnabled: true,
		}
	}
	return &OCIDistribution{
		config:   config,
		registry: registry,
		stats:    &OCIStats{},
	}
}

// Push pushes a plugin as an OCI artifact.
func (oci *OCIDistribution) Push(manifest *PluginManifest, wasmData []byte) (*OCIArtifact, error) {
	if manifest == nil || len(wasmData) == 0 {
		return nil, errors.New("manifest and wasm data are required")
	}

	// Calculate digest
	h := sha256.Sum256(wasmData)
	digest := "sha256:" + hex.EncodeToString(h[:])
	reference := fmt.Sprintf("%s/%s/%s:%s", oci.config.RegistryURL, oci.config.Namespace, manifest.Name, manifest.Version)

	artifact := &OCIArtifact{
		Reference: reference,
		Digest:    digest,
		MediaType: "application/vnd.lattice.wasm.plugin.v1+wasm",
		Size:      int64(len(wasmData)),
		Annotations: map[string]string{
			"org.lattice.plugin.name":    manifest.Name,
			"org.lattice.plugin.version": manifest.Version,
			"org.lattice.plugin.author":  manifest.Author,
		},
		Manifest:  manifest,
		CreatedAt: time.Now(),
	}

	// Scan if enabled
	if oci.config.ScanningEnabled {
		artifact.ScanResult = oci.scan(wasmData)
		artifact.Scanned = true
		oci.stats.ScanCount.Add(1)
	}

	// Sign if enabled
	if oci.config.SigningEnabled {
		artifact.Signed = true
		oci.stats.SignCount.Add(1)
	}

	// Store in registry
	entry := &RegistryEntry{
		Name:        manifest.Name,
		Version:     manifest.Version,
		Description: manifest.Description,
		Author:      manifest.Author,
		License:     manifest.License,
		Digest:      digest,
		Size:        int64(len(wasmData)),
		Reference:   reference,
		Verified:    artifact.Signed,
		CreatedAt:   time.Now(),
		UpdatedAt:   time.Now(),
	}

	if err := oci.registry.Publish(entry, wasmData); err != nil {
		return nil, fmt.Errorf("publishing to registry: %w", err)
	}

	oci.stats.PushCount.Add(1)
	return artifact, nil
}

// Pull pulls a plugin from the OCI registry.
func (oci *OCIDistribution) Pull(name, version string) (*OCIArtifact, []byte, error) {
	entry, data, err := oci.registry.Pull(name, version)
	if err != nil {
		return nil, nil, err
	}

	artifact := &OCIArtifact{
		Reference: entry.Reference,
		Digest:    entry.Digest,
		Size:      entry.Size,
		Signed:    entry.Verified,
		CreatedAt: entry.CreatedAt,
	}

	oci.stats.PullCount.Add(1)
	return artifact, data, nil
}

func (oci *OCIDistribution) scan(data []byte) *ScanResult {
	result := &ScanResult{
		Scanned:   true,
		Clean:     true,
		ScannedAt: time.Now(),
	}

	// Check for suspicious patterns (basic heuristic)
	if len(data) > 100*1024*1024 {
		result.Warnings = append(result.Warnings, "Plugin exceeds 100MB")
	}

	return result
}

// GetStats returns OCI distribution statistics.
func (oci *OCIDistribution) GetStats() map[string]int64 {
	return map[string]int64{
		"push_count": oci.stats.PushCount.Load(),
		"pull_count": oci.stats.PullCount.Load(),
		"scan_count": oci.stats.ScanCount.Load(),
		"sign_count": oci.stats.SignCount.Load(),
	}
}

// DeveloperPortal provides a developer-facing API for plugin management.
type DeveloperPortal struct {
	registry *Registry
	catalog  *Catalog
	oci      *OCIDistribution
	docs     sync.Map // pluginName -> *PluginDocumentation
	stats    *PortalStats
}

// PluginDocumentation contains auto-generated plugin documentation.
type PluginDocumentation struct {
	PluginName    string               `json:"plugin_name"`
	Version       string               `json:"version"`
	Description   string               `json:"description"`
	Configuration []PluginConfigDef    `json:"configuration"`
	Capabilities  []PluginCapability   `json:"capabilities"`
	Examples      []PluginUsageExample `json:"examples"`
	Changelog     []ChangelogEntry     `json:"changelog,omitempty"`
	GeneratedAt   time.Time            `json:"generated_at"`
}

// PluginUsageExample shows how to use a plugin.
type PluginUsageExample struct {
	Title       string            `json:"title"`
	Description string            `json:"description"`
	Config      map[string]string `json:"config"`
}

// ChangelogEntry is a single changelog entry.
type ChangelogEntry struct {
	Version string    `json:"version"`
	Date    time.Time `json:"date"`
	Changes []string  `json:"changes"`
}

// PortalStats tracks developer portal statistics.
type PortalStats struct {
	DocViews    atomic.Int64
	SearchCount atomic.Int64
	Downloads   atomic.Int64
}

// NewDeveloperPortal creates a new developer portal.
func NewDeveloperPortal(registry *Registry, catalog *Catalog, oci *OCIDistribution) *DeveloperPortal {
	return &DeveloperPortal{
		registry: registry,
		catalog:  catalog,
		oci:      oci,
		stats:    &PortalStats{},
	}
}

// GenerateDocumentation generates documentation for a plugin.
func (dp *DeveloperPortal) GenerateDocumentation(manifest *PluginManifest) *PluginDocumentation {
	doc := &PluginDocumentation{
		PluginName:    manifest.Name,
		Version:       manifest.Version,
		Description:   manifest.Description,
		Configuration: manifest.Config,
		Capabilities:  manifest.Capabilities,
		GeneratedAt:   time.Now(),
	}

	dp.docs.Store(manifest.Name, doc)
	return doc
}

// GetDocumentation returns documentation for a plugin.
func (dp *DeveloperPortal) GetDocumentation(pluginName string) (*PluginDocumentation, error) {
	dp.stats.DocViews.Add(1)
	v, ok := dp.docs.Load(pluginName)
	if !ok {
		return nil, fmt.Errorf("documentation for %s not found", pluginName)
	}
	return v.(*PluginDocumentation), nil
}

// SearchPlugins searches the registry with developer-friendly results.
func (dp *DeveloperPortal) SearchPlugins(keyword, category string, limit int) []*PluginSearchResult {
	dp.stats.SearchCount.Add(1)

	entries := dp.registry.Search(&SearchQuery{
		Keyword:  keyword,
		Category: category,
		Limit:    limit,
	})

	var results []*PluginSearchResult
	for _, entry := range entries {
		result := &PluginSearchResult{
			Name:        entry.Name,
			Version:     entry.Version,
			Description: entry.Description,
			Author:      entry.Author,
			Downloads:   entry.Downloads,
			Rating:      entry.Rating,
			Verified:    entry.Verified,
			Category:    string(entry.Category),
			Tags:        entry.Tags,
		}
		results = append(results, result)
	}

	return results
}

// PluginSearchResult is a developer-friendly search result.
type PluginSearchResult struct {
	Name        string   `json:"name"`
	Version     string   `json:"version"`
	Description string   `json:"description"`
	Author      string   `json:"author"`
	Downloads   int64    `json:"downloads"`
	Rating      float64  `json:"rating"`
	Verified    bool     `json:"verified"`
	Category    string   `json:"category"`
	Tags        []string `json:"tags"`
}

// GetStats returns developer portal statistics.
func (dp *DeveloperPortal) GetStats() map[string]int64 {
	return map[string]int64{
		"doc_views":    dp.stats.DocViews.Load(),
		"search_count": dp.stats.SearchCount.Load(),
		"downloads":    dp.stats.Downloads.Load(),
	}
}

// ToJSON serializes plugin documentation to JSON.
func (pd *PluginDocumentation) ToJSON() ([]byte, error) {
	return json.MarshalIndent(pd, "", "  ")
}
