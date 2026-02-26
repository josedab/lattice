package gitops

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// Logger defines the structured logging interface for the GitOps package.
type Logger interface {
	Info(msg string, fields ...map[string]any)
	Warn(msg string, fields ...map[string]any)
	Error(msg string, fields ...map[string]any)
}

type noopGitOpsLogger struct{}

func (noopGitOpsLogger) Info(_ string, _ ...map[string]any)  {}
func (noopGitOpsLogger) Warn(_ string, _ ...map[string]any)  {}
func (noopGitOpsLogger) Error(_ string, _ ...map[string]any) {}

// GitOpsController provides a unified interface for GitOps tools (Flux, ArgoCD).
type GitOpsController struct {
	config          *GitOpsConfig
	syncer          *ConfigSyncer
	driftDetector   *DriftDetector
	healthChecker   *HealthChecker
	webhookServer   *WebhookServer
	metricsExporter *MetricsExporter
	statusReporter  *StatusReporter
	logger          Logger
	mu              sync.RWMutex
}

// GitOpsConfig configures the GitOps controller.
type GitOpsConfig struct {
	// SyncerConfig for configuration synchronization
	SyncerConfig *SyncerConfig

	// DriftConfig for drift detection
	DriftConfig *DriftDetectorConfig

	// WebhookPort for receiving GitOps tool webhooks
	WebhookPort int

	// MetricsPort for Prometheus metrics
	MetricsPort int

	// HealthCheckInterval for liveness/readiness checks
	HealthCheckInterval time.Duration

	// EnableFluxIntegration enables Flux-specific features
	EnableFluxIntegration bool

	// EnableArgoCDIntegration enables ArgoCD-specific features
	EnableArgoCDIntegration bool

	// StatusReportingEnabled enables status reporting back to Git
	StatusReportingEnabled bool

	// SyncWaveEnabled enables Argo sync wave support
	SyncWaveEnabled bool

	// WebhookSecret is the shared secret for authenticating webhook requests.
	// When set, webhooks must include a valid X-Webhook-Secret header.
	WebhookSecret string
}

// NewGitOpsController creates a new GitOps controller.
func NewGitOpsController(config *GitOpsConfig) (*GitOpsController, error) {
	if config == nil {
		config = DefaultGitOpsConfig()
	}

	syncer, err := NewConfigSyncer(config.SyncerConfig)
	if err != nil {
		return nil, fmt.Errorf("creating syncer: %w", err)
	}

	controller := &GitOpsController{
		config:        config,
		syncer:        syncer,
		driftDetector: NewDriftDetector(config.DriftConfig),
		healthChecker: NewHealthChecker(config.HealthCheckInterval),
		logger:        noopGitOpsLogger{},
	}

	// Initialize webhook server
	if config.WebhookPort > 0 {
		controller.webhookServer = NewWebhookServer(config.WebhookPort, controller)
	}

	// Initialize metrics exporter
	if config.MetricsPort > 0 {
		controller.metricsExporter = NewMetricsExporter(config.MetricsPort)
	}

	// Initialize status reporter
	if config.StatusReportingEnabled {
		controller.statusReporter = NewStatusReporter()
	}

	return controller, nil
}

// DefaultGitOpsConfig returns default configuration.
func DefaultGitOpsConfig() *GitOpsConfig {
	return &GitOpsConfig{
		SyncerConfig:            DefaultSyncerConfig(),
		DriftConfig:             DefaultDriftDetectorConfig(),
		WebhookPort:             9443,
		MetricsPort:             9090,
		HealthCheckInterval:     10 * time.Second,
		EnableFluxIntegration:   true,
		EnableArgoCDIntegration: true,
		StatusReportingEnabled:  true,
		SyncWaveEnabled:         true,
	}
}

// Start starts the GitOps controller.
func (c *GitOpsController) Start(ctx context.Context) error {
	// Start syncer
	if err := c.syncer.Start(ctx); err != nil {
		return fmt.Errorf("starting syncer: %w", err)
	}

	// Start drift detector
	if err := c.driftDetector.Start(ctx); err != nil {
		return fmt.Errorf("starting drift detector: %w", err)
	}

	// Start health checker
	c.healthChecker.Start(ctx)

	// Start webhook server
	if c.webhookServer != nil {
		go c.webhookServer.Start(ctx)
	}

	// Start metrics exporter
	if c.metricsExporter != nil {
		go c.metricsExporter.Start(ctx)
	}

	// Register sync callbacks for drift detection
	c.syncer.RegisterCallback(func(event *SyncEvent) {
		if event.Type == SyncEventTypeCompleted {
			c.driftDetector.SetDesiredState(c.syncer.state.CurrentConfig, "syncer")
		}
	})

	return nil
}

// Stop stops the GitOps controller.
func (c *GitOpsController) Stop() error {
	if c.syncer != nil {
		c.syncer.Stop()
	}
	if c.driftDetector != nil {
		c.driftDetector.Stop()
	}
	if c.healthChecker != nil {
		c.healthChecker.Stop()
	}
	if c.webhookServer != nil {
		c.webhookServer.Stop()
	}
	if c.metricsExporter != nil {
		c.metricsExporter.Stop()
	}
	return nil
}

// GetStatus returns the current GitOps status.
func (c *GitOpsController) GetStatus() *GitOpsStatus {
	syncState := c.syncer.GetState()
	driftSummary := c.driftDetector.GetSummary()
	healthStatus := c.healthChecker.GetStatus()

	status := &GitOpsStatus{
		SyncStatus:   syncState.LastSyncStatus,
		LastSyncTime: syncState.LastSyncTime,
		SyncHash:     syncState.LastSyncHash,
		HasDrift:     driftSummary.HasDrift,
		DriftScore:   driftSummary.DriftScore,
		Health:       healthStatus,
		Conditions:   c.buildConditions(syncState, driftSummary, healthStatus),
	}

	return status
}

// GitOpsStatus represents the current GitOps status.
type GitOpsStatus struct {
	SyncStatus   SyncStatus        `json:"sync_status"`
	LastSyncTime time.Time         `json:"last_sync_time"`
	SyncHash     string            `json:"sync_hash"`
	HasDrift     bool              `json:"has_drift"`
	DriftScore   float64           `json:"drift_score"`
	Health       *HealthStatus     `json:"health"`
	Conditions   []StatusCondition `json:"conditions"`
}

// StatusCondition represents a Kubernetes-style status condition.
type StatusCondition struct {
	Type               string    `json:"type"`
	Status             string    `json:"status"` // True, False, Unknown
	LastTransitionTime time.Time `json:"lastTransitionTime"`
	Reason             string    `json:"reason"`
	Message            string    `json:"message"`
}

// buildConditions builds status conditions.
func (c *GitOpsController) buildConditions(syncState *SyncState, driftSummary *DriftSummary, healthStatus *HealthStatus) []StatusCondition {
	conditions := make([]StatusCondition, 0)

	// Synced condition
	syncedStatus := "True"
	syncedReason := "Synced"
	syncedMessage := "Configuration is synchronized"
	if syncState.LastSyncStatus == SyncStatusFailed {
		syncedStatus = "False"
		syncedReason = "SyncFailed"
		syncedMessage = syncState.LastError
	}
	conditions = append(conditions, StatusCondition{
		Type:               "Synced",
		Status:             syncedStatus,
		LastTransitionTime: syncState.LastSyncTime,
		Reason:             syncedReason,
		Message:            syncedMessage,
	})

	// Healthy condition
	healthyStatus := "True"
	healthyReason := "Healthy"
	healthyMessage := "All checks passing"
	if !healthStatus.Ready {
		healthyStatus = "False"
		healthyReason = "NotReady"
		healthyMessage = "Health checks failing"
	}
	conditions = append(conditions, StatusCondition{
		Type:               "Healthy",
		Status:             healthyStatus,
		LastTransitionTime: time.Now(),
		Reason:             healthyReason,
		Message:            healthyMessage,
	})

	// Drift-free condition
	driftStatus := "True"
	driftReason := "NoDrift"
	driftMessage := "No configuration drift detected"
	if driftSummary.HasDrift {
		driftStatus = "False"
		driftReason = "DriftDetected"
		driftMessage = fmt.Sprintf("Drift detected: %d differences, score: %.2f", driftSummary.TotalDiffs, driftSummary.DriftScore)
	}
	conditions = append(conditions, StatusCondition{
		Type:               "DriftFree",
		Status:             driftStatus,
		LastTransitionTime: driftSummary.LastCheckTime,
		Reason:             driftReason,
		Message:            driftMessage,
	})

	return conditions
}

// HealthChecker performs health checks.
type HealthChecker struct {
	interval time.Duration
	status   *HealthStatus
	checks   []HealthCheck
	mu       sync.RWMutex
	stopChan chan struct{}
}

// HealthStatus represents health status.
type HealthStatus struct {
	Live      bool          `json:"live"`
	Ready     bool          `json:"ready"`
	LastCheck time.Time     `json:"last_check"`
	Checks    []CheckResult `json:"checks"`
}

// CheckResult represents a health check result.
type CheckResult struct {
	Name    string `json:"name"`
	Passed  bool   `json:"passed"`
	Message string `json:"message,omitempty"`
}

// HealthCheck is a health check function.
type HealthCheck func() CheckResult

// NewHealthChecker creates a new health checker.
func NewHealthChecker(interval time.Duration) *HealthChecker {
	return &HealthChecker{
		interval: interval,
		status:   &HealthStatus{Live: true, Ready: true},
		checks:   make([]HealthCheck, 0),
		stopChan: make(chan struct{}),
	}
}

// AddCheck adds a health check.
func (h *HealthChecker) AddCheck(check HealthCheck) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.checks = append(h.checks, check)
}

// Start starts health checking.
func (h *HealthChecker) Start(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(h.interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-h.stopChan:
				return
			case <-ticker.C:
				h.runChecks()
			}
		}
	}()
}

// Stop stops health checking.
func (h *HealthChecker) Stop() {
	close(h.stopChan)
}

// runChecks runs all health checks.
func (h *HealthChecker) runChecks() {
	h.mu.Lock()
	defer h.mu.Unlock()

	results := make([]CheckResult, 0, len(h.checks))
	allPassed := true

	for _, check := range h.checks {
		result := check()
		results = append(results, result)
		if !result.Passed {
			allPassed = false
		}
	}

	h.status = &HealthStatus{
		Live:      true,
		Ready:     allPassed,
		LastCheck: time.Now(),
		Checks:    results,
	}
}

// GetStatus returns the current health status.
func (h *HealthChecker) GetStatus() *HealthStatus {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.status
}

// WebhookServer handles GitOps webhooks.
type WebhookServer struct {
	port       int
	controller *GitOpsController
	server     *http.Server
}

// NewWebhookServer creates a new webhook server.
func NewWebhookServer(port int, controller *GitOpsController) *WebhookServer {
	ws := &WebhookServer{
		port:       port,
		controller: controller,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/health", ws.handleHealth)
	mux.HandleFunc("/ready", ws.handleReady)
	mux.HandleFunc("/webhook/flux", ws.requireWebhookSecret(ws.handleFluxWebhook))
	mux.HandleFunc("/webhook/argocd", ws.requireWebhookSecret(ws.handleArgoCDWebhook))
	mux.HandleFunc("/api/v1/status", ws.requireWebhookSecret(ws.handleStatus))
	mux.HandleFunc("/api/v1/sync", ws.requireWebhookSecret(ws.handleSync))
	mux.HandleFunc("/api/v1/drift", ws.requireWebhookSecret(ws.handleDrift))

	ws.server = &http.Server{
		Addr:    fmt.Sprintf(":%d", port),
		Handler: mux,
	}

	return ws
}

// Start starts the webhook server.
func (ws *WebhookServer) Start(ctx context.Context) error {
	go func() {
		<-ctx.Done()
		ws.Stop()
	}()
	return ws.server.ListenAndServe()
}

// Stop stops the webhook server.
func (ws *WebhookServer) Stop() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ws.server.Shutdown(ctx)
}

// requireWebhookSecret wraps a handler to require webhook secret authentication.
// If no secret is configured, requests pass through (backwards compatible).
func (ws *WebhookServer) requireWebhookSecret(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		secret := ws.controller.config.WebhookSecret
		if secret != "" {
			provided := r.Header.Get("X-Webhook-Secret")
			if subtle.ConstantTimeCompare([]byte(provided), []byte(secret)) != 1 {
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
				return
			}
		}
		next(w, r)
	}
}

// handleHealth handles liveness probe.
func (ws *WebhookServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	status := ws.controller.healthChecker.GetStatus()
	if status.Live {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte("Not Live"))
	}
}

// handleReady handles readiness probe.
func (ws *WebhookServer) handleReady(w http.ResponseWriter, r *http.Request) {
	status := ws.controller.healthChecker.GetStatus()
	if status.Ready {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("Ready"))
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte("Not Ready"))
	}
}

// handleFluxWebhook handles Flux webhook notifications.
func (ws *WebhookServer) handleFluxWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var payload FluxWebhookPayload
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, "Invalid payload", http.StatusBadRequest)
		return
	}

	// Trigger sync based on Flux event
	if payload.Severity == "info" && payload.InvolvedObject.Kind == "GitRepository" {
		go ws.controller.syncer.ForceSync(context.Background())
	}

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "received"})
}

// FluxWebhookPayload represents a Flux webhook payload.
type FluxWebhookPayload struct {
	InvolvedObject struct {
		Kind      string `json:"kind"`
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	} `json:"involvedObject"`
	Severity string `json:"severity"`
	Message  string `json:"message"`
	Reason   string `json:"reason"`
}

// handleArgoCDWebhook handles ArgoCD webhook notifications.
func (ws *WebhookServer) handleArgoCDWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var payload ArgoCDWebhookPayload
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, "Invalid payload", http.StatusBadRequest)
		return
	}

	// Trigger sync based on ArgoCD event
	switch payload.Type {
	case "Synced", "SyncError", "ResourceUpdated":
		go ws.controller.syncer.ForceSync(context.Background())
	}

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "received"})
}

// ArgoCDWebhookPayload represents an ArgoCD webhook payload.
type ArgoCDWebhookPayload struct {
	Type        string `json:"type"`
	Application struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	} `json:"application"`
	SyncStatus   string `json:"syncStatus"`
	HealthStatus string `json:"healthStatus"`
}

// handleStatus returns GitOps status.
func (ws *WebhookServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	status := ws.controller.GetStatus()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(status)
}

// handleSync triggers a sync.
func (ws *WebhookServer) handleSync(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	err := ws.controller.syncer.ForceSync(r.Context())
	if err != nil {
		ws.controller.logger.Error("sync failed", map[string]any{"error": err.Error()})
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(map[string]string{"error": "sync failed"})
		return
	}

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "sync triggered"})
}

// handleDrift returns drift status.
func (ws *WebhookServer) handleDrift(w http.ResponseWriter, r *http.Request) {
	summary := ws.controller.driftDetector.GetSummary()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(summary)
}

// MetricsExporter exports Prometheus metrics.
type MetricsExporter struct {
	port   int
	server *http.Server
}

// NewMetricsExporter creates a new metrics exporter.
func NewMetricsExporter(port int) *MetricsExporter {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		// Prometheus metrics would be exposed here
		w.Header().Set("Content-Type", "text/plain")
		w.Write([]byte("# GitOps metrics\n"))
	})

	return &MetricsExporter{
		port: port,
		server: &http.Server{
			Addr:    fmt.Sprintf(":%d", port),
			Handler: mux,
		},
	}
}

// Start starts the metrics exporter.
func (m *MetricsExporter) Start(ctx context.Context) error {
	go func() {
		<-ctx.Done()
		m.Stop()
	}()
	return m.server.ListenAndServe()
}

// Stop stops the metrics exporter.
func (m *MetricsExporter) Stop() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	m.server.Shutdown(ctx)
}

// StatusReporter reports status back to Git.
type StatusReporter struct {
	mu sync.RWMutex
}

// NewStatusReporter creates a new status reporter.
func NewStatusReporter() *StatusReporter {
	return &StatusReporter{}
}

// ReportStatus reports status to Git (commit status, PR comment, etc.).
func (r *StatusReporter) ReportStatus(ctx context.Context, status *GitOpsStatus) error {
	// This would integrate with GitHub/GitLab APIs to report status
	return nil
}

// SyncWave represents an ArgoCD sync wave.
type SyncWave struct {
	Wave      int
	Resources []SyncResource
}

// SyncResource represents a resource in a sync wave.
type SyncResource struct {
	Name      string
	Kind      string
	Namespace string
	Order     int
}

// SyncWaveManager manages ArgoCD sync waves.
type SyncWaveManager struct {
	waves []SyncWave
	mu    sync.RWMutex
}

// NewSyncWaveManager creates a new sync wave manager.
func NewSyncWaveManager() *SyncWaveManager {
	return &SyncWaveManager{
		waves: make([]SyncWave, 0),
	}
}

// AddWave adds a sync wave.
func (m *SyncWaveManager) AddWave(wave SyncWave) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.waves = append(m.waves, wave)
}

// GetWaves returns all sync waves sorted by wave number.
func (m *SyncWaveManager) GetWaves() []SyncWave {
	m.mu.RLock()
	defer m.mu.RUnlock()

	waves := make([]SyncWave, len(m.waves))
	copy(waves, m.waves)

	// Sort by wave number
	for i := 0; i < len(waves)-1; i++ {
		for j := i + 1; j < len(waves); j++ {
			if waves[j].Wave < waves[i].Wave {
				waves[i], waves[j] = waves[j], waves[i]
			}
		}
	}

	return waves
}

// ExecuteWaves executes sync waves in order.
func (m *SyncWaveManager) ExecuteWaves(ctx context.Context, handler func(resource SyncResource) error) error {
	waves := m.GetWaves()

	for _, wave := range waves {
		for _, resource := range wave.Resources {
			if err := handler(resource); err != nil {
				return fmt.Errorf("wave %d, resource %s: %w", wave.Wave, resource.Name, err)
			}
		}
	}

	return nil
}

// GitOpsAnnotations contains standard GitOps annotations.
type GitOpsAnnotations struct {
	SyncWave         string `json:"argocd.argoproj.io/sync-wave,omitempty"`
	SyncOptions      string `json:"argocd.argoproj.io/sync-options,omitempty"`
	Hook             string `json:"argocd.argoproj.io/hook,omitempty"`
	HookDeletePolicy string `json:"argocd.argoproj.io/hook-delete-policy,omitempty"`
	FluxReconcileAt  string `json:"reconcile.fluxcd.io/requestedAt,omitempty"`
	FluxForceAt      string `json:"fluxcd.io/force-request,omitempty"`
}

// ParseAnnotations parses GitOps annotations from a map.
func ParseAnnotations(annotations map[string]string) *GitOpsAnnotations {
	return &GitOpsAnnotations{
		SyncWave:         annotations["argocd.argoproj.io/sync-wave"],
		SyncOptions:      annotations["argocd.argoproj.io/sync-options"],
		Hook:             annotations["argocd.argoproj.io/hook"],
		HookDeletePolicy: annotations["argocd.argoproj.io/hook-delete-policy"],
		FluxReconcileAt:  annotations["reconcile.fluxcd.io/requestedAt"],
		FluxForceAt:      annotations["fluxcd.io/force-request"],
	}
}
