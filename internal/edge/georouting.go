package edge

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lattice-proxy/lattice/internal/observability"
)

// GeoRouter routes requests based on geographic location.
type GeoRouter struct {
	config      *GeoRouterConfig
	regions     sync.Map // map[string]*Region
	geoIP       GeoIPResolver
	stats       *GeoRouterStats
	promMetrics *observability.NextGenMetrics
	mu          sync.RWMutex
}

// GeoRouterConfig configures the geo router.
type GeoRouterConfig struct {
	// Default region when geo lookup fails
	DefaultRegion string

	// Enable latency-based routing
	EnableLatencyRouting bool

	// Enable failover to other regions
	EnableFailover bool

	// Failover threshold (consecutive failures)
	FailoverThreshold int

	// Health check interval
	HealthCheckInterval time.Duration

	// Max distance for nearest region (km)
	MaxDistanceKm float64

	// Sticky sessions duration
	StickySessionDuration time.Duration

	// Enable geo-fencing
	EnableGeoFencing bool
}

// Region represents a geographic region with endpoints.
type Region struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Code        string            `json:"code"` // ISO country/region code
	Latitude    float64           `json:"latitude"`
	Longitude   float64           `json:"longitude"`
	Endpoints   []*RegionEndpoint `json:"endpoints"`
	Priority    int               `json:"priority"`
	Weight      int               `json:"weight"`
	Enabled     bool              `json:"enabled"`
	MaxCapacity int               `json:"max_capacity,omitempty"`
	Tags        []string          `json:"tags,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`

	// Runtime state
	healthy     atomic.Bool
	activeConns atomic.Int64
	latencyMs   atomic.Int64
	failures    atomic.Int32
}

// RegionEndpoint represents an endpoint within a region.
type RegionEndpoint struct {
	ID       string            `json:"id"`
	Address  string            `json:"address"`
	Weight   int               `json:"weight"`
	Priority int               `json:"priority"`
	Healthy  bool              `json:"healthy"`
	Tags     []string          `json:"tags,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`

	// Runtime state
	failures  atomic.Int32
	latencyMs atomic.Int64
	lastCheck atomic.Int64
}

// GeoIPResolver resolves IP addresses to geographic locations.
type GeoIPResolver interface {
	Resolve(ip string) (*GeoLocation, error)
}

// GeoLocation represents a geographic location.
type GeoLocation struct {
	IP          string  `json:"ip"`
	Country     string  `json:"country"`
	CountryCode string  `json:"country_code"`
	Region      string  `json:"region"`
	RegionCode  string  `json:"region_code"`
	City        string  `json:"city"`
	Latitude    float64 `json:"latitude"`
	Longitude   float64 `json:"longitude"`
	Timezone    string  `json:"timezone,omitempty"`
	ISP         string  `json:"isp,omitempty"`
	ASN         string  `json:"asn,omitempty"`
}

// GeoRouterStats tracks geo router statistics.
type GeoRouterStats struct {
	Requests          atomic.Int64
	GeoLookups        atomic.Int64
	GeoLookupErrors   atomic.Int64
	RegionSelections  atomic.Int64
	Failovers         atomic.Int64
	NoRegionAvailable atomic.Int64
	ByRegion          sync.Map // map[string]*atomic.Int64
}

// NewGeoRouter creates a new geo router.
func NewGeoRouter(config *GeoRouterConfig) *GeoRouter {
	if config == nil {
		config = &GeoRouterConfig{
			DefaultRegion:         "default",
			EnableLatencyRouting:  true,
			EnableFailover:        true,
			FailoverThreshold:     3,
			HealthCheckInterval:   30 * time.Second,
			MaxDistanceKm:         5000,
			StickySessionDuration: 30 * time.Minute,
		}
	}

	gr := &GeoRouter{
		config: config,
		stats:  &GeoRouterStats{},
	}

	return gr
}

// SetMetricsCollector sets the Prometheus metrics collector.
func (gr *GeoRouter) SetMetricsCollector(m *observability.NextGenMetrics) {
	gr.mu.Lock()
	defer gr.mu.Unlock()
	gr.promMetrics = m
}

// SetGeoIPResolver sets the GeoIP resolver.
func (gr *GeoRouter) SetGeoIPResolver(resolver GeoIPResolver) {
	gr.mu.Lock()
	defer gr.mu.Unlock()
	gr.geoIP = resolver
}

// AddRegion adds a region.
func (gr *GeoRouter) AddRegion(region *Region) error {
	if region.ID == "" {
		return fmt.Errorf("region ID is required")
	}

	region.Enabled = true
	region.healthy.Store(true)

	gr.regions.Store(region.ID, region)
	return nil
}

// RemoveRegion removes a region.
func (gr *GeoRouter) RemoveRegion(id string) {
	gr.regions.Delete(id)
}

// GetRegion returns a region by ID.
func (gr *GeoRouter) GetRegion(id string) *Region {
	if v, ok := gr.regions.Load(id); ok {
		return v.(*Region)
	}
	return nil
}

// ListRegions returns all regions.
func (gr *GeoRouter) ListRegions() []*Region {
	var regions []*Region
	gr.regions.Range(func(key, value interface{}) bool {
		regions = append(regions, value.(*Region))
		return true
	})
	return regions
}

// Route routes a request to the best region.
func (gr *GeoRouter) Route(ctx context.Context, req *http.Request) (*Region, *RegionEndpoint, error) {
	start := time.Now()
	gr.stats.Requests.Add(1)

	// Get client IP
	clientIP := extractClientIP(req)

	// Resolve geo location
	var location *GeoLocation
	sourceRegion := "unknown"
	if gr.geoIP != nil {
		gr.stats.GeoLookups.Add(1)
		loc, err := gr.geoIP.Resolve(clientIP)
		if err != nil {
			gr.stats.GeoLookupErrors.Add(1)
		} else {
			location = loc
			if loc.CountryCode != "" {
				sourceRegion = loc.CountryCode
			}
		}
	}

	// Select best region
	region, err := gr.selectRegion(ctx, location)
	if err != nil {
		gr.stats.NoRegionAvailable.Add(1)
		return nil, nil, err
	}

	gr.stats.RegionSelections.Add(1)
	gr.recordRegionSelection(region.ID)

	// Record Prometheus metrics for routing decision
	if gr.promMetrics != nil {
		duration := time.Since(start)
		gr.promMetrics.RecordEdgeGeoRouting(sourceRegion, region.ID, "route", duration)
	}

	// Select endpoint within region
	endpoint := gr.selectEndpoint(region)
	if endpoint == nil {
		// Try failover
		if gr.config.EnableFailover {
			return gr.failover(ctx, region, location)
		}
		return nil, nil, fmt.Errorf("no healthy endpoints in region %s", region.ID)
	}

	return region, endpoint, nil
}

func (gr *GeoRouter) selectRegion(ctx context.Context, location *GeoLocation) (*Region, error) {
	regions := gr.ListRegions()
	if len(regions) == 0 {
		return nil, fmt.Errorf("no regions configured")
	}

	// Filter healthy and enabled regions
	var available []*Region
	for _, r := range regions {
		if r.Enabled && r.healthy.Load() {
			available = append(available, r)
		}
	}

	if len(available) == 0 {
		return nil, fmt.Errorf("no healthy regions available")
	}

	// If no location, return region with highest priority
	if location == nil {
		return gr.selectByPriority(available), nil
	}

	// Calculate distances and scores
	type regionScore struct {
		region   *Region
		distance float64
		latency  int64
		score    float64
	}

	var scores []regionScore
	for _, r := range available {
		distance := haversineDistance(location.Latitude, location.Longitude, r.Latitude, r.Longitude)

		// Skip if too far
		if gr.config.MaxDistanceKm > 0 && distance > gr.config.MaxDistanceKm {
			continue
		}

		score := regionScore{
			region:   r,
			distance: distance,
			latency:  r.latencyMs.Load(),
		}

		// Calculate composite score (lower is better)
		// Weight: distance (50%), latency (30%), priority (20%)
		distanceScore := distance / 1000             // Normalize to 0-10 range (for <10000km)
		latencyScore := float64(score.latency) / 100 // Normalize to 0-10 range (for <1000ms)
		priorityScore := float64(10 - r.Priority)    // Invert priority (higher priority = lower score)

		score.score = distanceScore*0.5 + latencyScore*0.3 + priorityScore*0.2
		scores = append(scores, score)
	}

	if len(scores) == 0 {
		// All regions too far, use priority-based selection
		return gr.selectByPriority(available), nil
	}

	// Sort by score (lower is better)
	sort.Slice(scores, func(i, j int) bool {
		return scores[i].score < scores[j].score
	})

	return scores[0].region, nil
}

func (gr *GeoRouter) selectByPriority(regions []*Region) *Region {
	if len(regions) == 0 {
		return nil
	}

	// Sort by priority (higher first)
	sort.Slice(regions, func(i, j int) bool {
		return regions[i].Priority > regions[j].Priority
	})

	return regions[0]
}

func (gr *GeoRouter) selectEndpoint(region *Region) *RegionEndpoint {
	if len(region.Endpoints) == 0 {
		return nil
	}

	// Filter healthy endpoints
	var healthy []*RegionEndpoint
	for _, ep := range region.Endpoints {
		if ep.Healthy && ep.failures.Load() < int32(gr.config.FailoverThreshold) {
			healthy = append(healthy, ep)
		}
	}

	if len(healthy) == 0 {
		return nil
	}

	// Weighted selection
	totalWeight := 0
	for _, ep := range healthy {
		weight := ep.Weight
		if weight <= 0 {
			weight = 1
		}
		totalWeight += weight
	}

	// Simple round-robin for now (could be enhanced with weighted random)
	return healthy[0]
}

func (gr *GeoRouter) failover(ctx context.Context, failedRegion *Region, location *GeoLocation) (*Region, *RegionEndpoint, error) {
	gr.stats.Failovers.Add(1)

	// Mark region as unhealthy
	failedRegion.healthy.Store(false)

	// Try other regions
	regions := gr.ListRegions()
	for _, r := range regions {
		if r.ID == failedRegion.ID {
			continue
		}
		if !r.Enabled || !r.healthy.Load() {
			continue
		}

		endpoint := gr.selectEndpoint(r)
		if endpoint != nil {
			return r, endpoint, nil
		}
	}

	return nil, nil, fmt.Errorf("no failover regions available")
}

func (gr *GeoRouter) recordRegionSelection(regionID string) {
	counter, _ := gr.stats.ByRegion.LoadOrStore(regionID, &atomic.Int64{})
	counter.(*atomic.Int64).Add(1)
}

// RecordLatency records the latency for a region.
func (gr *GeoRouter) RecordLatency(regionID string, latencyMs int64) {
	if region := gr.GetRegion(regionID); region != nil {
		// Exponential moving average
		current := region.latencyMs.Load()
		newLatency := (current*9 + latencyMs) / 10
		region.latencyMs.Store(newLatency)
	}
}

// RecordFailure records a failure for a region.
func (gr *GeoRouter) RecordFailure(regionID string) {
	if region := gr.GetRegion(regionID); region != nil {
		failures := region.failures.Add(1)
		if failures >= int32(gr.config.FailoverThreshold) {
			region.healthy.Store(false)
		}
	}
}

// RecordSuccess records a success for a region.
func (gr *GeoRouter) RecordSuccess(regionID string) {
	if region := gr.GetRegion(regionID); region != nil {
		region.failures.Store(0)
		region.healthy.Store(true)
	}
}

// GetStats returns router statistics.
func (gr *GeoRouter) GetStats() map[string]interface{} {
	byRegion := make(map[string]int64)
	gr.stats.ByRegion.Range(func(key, value interface{}) bool {
		byRegion[key.(string)] = value.(*atomic.Int64).Load()
		return true
	})

	return map[string]interface{}{
		"requests":            gr.stats.Requests.Load(),
		"geo_lookups":         gr.stats.GeoLookups.Load(),
		"geo_lookup_errors":   gr.stats.GeoLookupErrors.Load(),
		"region_selections":   gr.stats.RegionSelections.Load(),
		"failovers":           gr.stats.Failovers.Load(),
		"no_region_available": gr.stats.NoRegionAvailable.Load(),
		"by_region":           byRegion,
	}
}

// GeoFence represents a geographic boundary.
type GeoFence struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Type        GeoFenceType      `json:"type"`
	Coordinates []GeoCoordinate   `json:"coordinates"`
	Center      *GeoCoordinate    `json:"center,omitempty"`
	RadiusKm    float64           `json:"radius_km,omitempty"`
	Countries   []string          `json:"countries,omitempty"`
	Action      GeoFenceAction    `json:"action"`
	Priority    int               `json:"priority"`
	Enabled     bool              `json:"enabled"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// GeoFenceType represents the type of geo fence.
type GeoFenceType string

const (
	// GeoFenceTypePolygon defines a geo fence bounded by a polygon of coordinates.
	GeoFenceTypePolygon GeoFenceType = "polygon"
	// GeoFenceTypeCircle defines a geo fence bounded by a center point and radius.
	GeoFenceTypeCircle GeoFenceType = "circle"
	// GeoFenceTypeCountry defines a geo fence bounded by country codes.
	GeoFenceTypeCountry GeoFenceType = "country"
	// GeoFenceTypeContinent defines a geo fence bounded by continent.
	GeoFenceTypeContinent GeoFenceType = "continent"
)

// GeoFenceAction represents the action when geo fence matches.
type GeoFenceAction string

const (
	// GeoFenceActionAllow allows requests matching the geo fence.
	GeoFenceActionAllow GeoFenceAction = "allow"
	// GeoFenceActionDeny denies requests matching the geo fence.
	GeoFenceActionDeny GeoFenceAction = "deny"
	// GeoFenceActionRedirect redirects requests matching the geo fence.
	GeoFenceActionRedirect GeoFenceAction = "redirect"
	// GeoFenceActionRoute routes requests matching the geo fence to a specific region.
	GeoFenceActionRoute GeoFenceAction = "route"
)

// GeoCoordinate represents a geographic coordinate.
type GeoCoordinate struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
}

// GeoFenceManager manages geo fences.
type GeoFenceManager struct {
	fences sync.Map // map[string]*GeoFence
	mu     sync.RWMutex
}

// NewGeoFenceManager creates a new geo fence manager.
func NewGeoFenceManager() *GeoFenceManager {
	return &GeoFenceManager{}
}

// AddFence adds a geo fence.
func (gm *GeoFenceManager) AddFence(fence *GeoFence) error {
	if fence.ID == "" {
		return fmt.Errorf("fence ID is required")
	}

	fence.Enabled = true
	gm.fences.Store(fence.ID, fence)
	return nil
}

// RemoveFence removes a geo fence.
func (gm *GeoFenceManager) RemoveFence(id string) {
	gm.fences.Delete(id)
}

// Check checks if a location matches any geo fence.
func (gm *GeoFenceManager) Check(location *GeoLocation) (*GeoFence, GeoFenceAction) {
	var matchedFence *GeoFence
	var highestPriority int = -1

	gm.fences.Range(func(key, value interface{}) bool {
		fence := value.(*GeoFence)
		if !fence.Enabled {
			return true
		}

		if gm.matches(fence, location) {
			if fence.Priority > highestPriority {
				matchedFence = fence
				highestPriority = fence.Priority
			}
		}
		return true
	})

	if matchedFence != nil {
		return matchedFence, matchedFence.Action
	}

	return nil, GeoFenceActionAllow
}

func (gm *GeoFenceManager) matches(fence *GeoFence, location *GeoLocation) bool {
	switch fence.Type {
	case GeoFenceTypeCircle:
		if fence.Center == nil {
			return false
		}
		distance := haversineDistance(
			location.Latitude, location.Longitude,
			fence.Center.Latitude, fence.Center.Longitude,
		)
		return distance <= fence.RadiusKm

	case GeoFenceTypeCountry:
		for _, country := range fence.Countries {
			if strings.EqualFold(country, location.CountryCode) {
				return true
			}
		}
		return false

	case GeoFenceTypePolygon:
		return pointInPolygon(location.Latitude, location.Longitude, fence.Coordinates)

	default:
		return false
	}
}

// Helper functions

func extractClientIP(req *http.Request) string {
	// Check X-Forwarded-For header
	if xff := req.Header.Get("X-Forwarded-For"); xff != "" {
		ips := strings.Split(xff, ",")
		if len(ips) > 0 {
			return strings.TrimSpace(ips[0])
		}
	}

	// Check X-Real-IP header
	if xri := req.Header.Get("X-Real-IP"); xri != "" {
		return xri
	}

	// Check CF-Connecting-IP header (Cloudflare)
	if cfIP := req.Header.Get("CF-Connecting-IP"); cfIP != "" {
		return cfIP
	}

	// Fall back to RemoteAddr
	ip, _, err := net.SplitHostPort(req.RemoteAddr)
	if err != nil {
		return req.RemoteAddr
	}
	return ip
}

func haversineDistance(lat1, lon1, lat2, lon2 float64) float64 {
	const earthRadiusKm = 6371.0

	lat1Rad := lat1 * math.Pi / 180
	lat2Rad := lat2 * math.Pi / 180
	deltaLat := (lat2 - lat1) * math.Pi / 180
	deltaLon := (lon2 - lon1) * math.Pi / 180

	a := math.Sin(deltaLat/2)*math.Sin(deltaLat/2) +
		math.Cos(lat1Rad)*math.Cos(lat2Rad)*
			math.Sin(deltaLon/2)*math.Sin(deltaLon/2)
	c := 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))

	return earthRadiusKm * c
}

func pointInPolygon(lat, lon float64, polygon []GeoCoordinate) bool {
	if len(polygon) < 3 {
		return false
	}

	inside := false
	j := len(polygon) - 1

	for i := 0; i < len(polygon); i++ {
		xi, yi := polygon[i].Longitude, polygon[i].Latitude
		xj, yj := polygon[j].Longitude, polygon[j].Latitude

		if ((yi > lat) != (yj > lat)) &&
			(lon < (xj-xi)*(lat-yi)/(yj-yi)+xi) {
			inside = !inside
		}
		j = i
	}

	return inside
}

// SimpleGeoIPResolver provides a simple GeoIP resolver.
type SimpleGeoIPResolver struct {
	database map[string]*GeoLocation
	mu       sync.RWMutex
}

// NewSimpleGeoIPResolver creates a simple GeoIP resolver.
func NewSimpleGeoIPResolver() *SimpleGeoIPResolver {
	return &SimpleGeoIPResolver{
		database: make(map[string]*GeoLocation),
	}
}

// AddEntry adds a GeoIP entry.
func (r *SimpleGeoIPResolver) AddEntry(ip string, location *GeoLocation) {
	r.mu.Lock()
	defer r.mu.Unlock()
	location.IP = ip
	r.database[ip] = location
}

// Resolve resolves an IP to a location.
func (r *SimpleGeoIPResolver) Resolve(ip string) (*GeoLocation, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if loc, ok := r.database[ip]; ok {
		return loc, nil
	}

	// Try prefix matching for CIDR ranges
	parsedIP := net.ParseIP(ip)
	if parsedIP != nil {
		for dbIP, loc := range r.database {
			if strings.Contains(dbIP, "/") {
				_, cidr, err := net.ParseCIDR(dbIP)
				if err == nil && cidr.Contains(parsedIP) {
					return loc, nil
				}
			}
		}
	}

	return nil, fmt.Errorf("IP not found: %s", ip)
}

// HTTPGeoIPResolver resolves IPs using an HTTP API.
type HTTPGeoIPResolver struct {
	client   *http.Client
	apiURL   string
	apiKey   string
	cache    sync.Map // map[string]*cachedLocation
	cacheTTL time.Duration
}

type cachedLocation struct {
	location  *GeoLocation
	expiresAt time.Time
}

// NewHTTPGeoIPResolver creates an HTTP-based GeoIP resolver.
func NewHTTPGeoIPResolver(apiURL, apiKey string, cacheTTL time.Duration) *HTTPGeoIPResolver {
	return &HTTPGeoIPResolver{
		client:   &http.Client{Timeout: 5 * time.Second},
		apiURL:   apiURL,
		apiKey:   apiKey,
		cacheTTL: cacheTTL,
	}
}

// Resolve resolves an IP using the HTTP API.
func (r *HTTPGeoIPResolver) Resolve(ip string) (*GeoLocation, error) {
	// Check cache
	if cached, ok := r.cache.Load(ip); ok {
		cl := cached.(*cachedLocation)
		if time.Now().Before(cl.expiresAt) {
			return cl.location, nil
		}
		r.cache.Delete(ip)
	}

	// Make API request
	url := fmt.Sprintf("%s/%s", r.apiURL, ip)
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}

	if r.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+r.apiKey)
	}

	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("API returned status %d", resp.StatusCode)
	}

	var location GeoLocation
	if err := json.NewDecoder(resp.Body).Decode(&location); err != nil {
		return nil, err
	}

	// Cache result
	r.cache.Store(ip, &cachedLocation{
		location:  &location,
		expiresAt: time.Now().Add(r.cacheTTL),
	})

	return &location, nil
}

// GeoRoutingMiddleware provides HTTP middleware for geo routing.
func GeoRoutingMiddleware(router *GeoRouter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			region, endpoint, err := router.Route(r.Context(), r)
			if err != nil {
				http.Error(w, "No region available", http.StatusServiceUnavailable)
				return
			}

			// Add routing info to request context and headers
			r.Header.Set("X-Geo-Region", region.ID)
			r.Header.Set("X-Geo-Endpoint", endpoint.ID)

			// Could modify request to route to specific endpoint
			// For now, just add headers and continue

			next.ServeHTTP(w, r)
		})
	}
}
