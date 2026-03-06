// Package router implements the HTTP routing engine.
package router

import (
	"fmt"
	"math/rand"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/lattice-proxy/lattice/pkg/types"
)

// Router matches incoming requests to upstream clusters.
type Router struct {
	virtualHosts map[string]*VirtualHost
	defaultHost  *VirtualHost
	mu           sync.RWMutex
}

// VirtualHost groups routes by domain.
type VirtualHost struct {
	Name    string
	Domains []string
	Routes  []*Route
}

// queryParamMatcher matches request query parameters with regex.
type queryParamMatcher struct {
	name  string
	regex *regexp.Regexp
}

// Route defines matching criteria and actions.
type Route struct {
	Config             *types.RouteConfig
	pathMatcher        pathMatcher
	headerMatchers     []headerMatcher
	queryParamMatchers []queryParamMatcher
	methodSet          map[string]struct{}
}

// pathMatcher interface for different path matching strategies.
type pathMatcher interface {
	Match(path string) bool
}

// prefixMatcher matches path prefixes.
type prefixMatcher struct {
	prefix string
}

func (m *prefixMatcher) Match(path string) bool {
	return strings.HasPrefix(path, m.prefix)
}

// exactMatcher matches exact paths.
type exactMatcher struct {
	path string
}

func (m *exactMatcher) Match(path string) bool {
	return path == m.path
}

// regexMatcher matches paths with regex.
type regexMatcher struct {
	regex *regexp.Regexp
}

func (m *regexMatcher) Match(path string) bool {
	return m.regex.MatchString(path)
}

// headerMatcher matches request headers.
type headerMatcher struct {
	name  string
	exact string
	regex *regexp.Regexp
}

func (m *headerMatcher) Match(headers http.Header) bool {
	value := headers.Get(m.name)
	if m.exact != "" {
		return value == m.exact
	}
	if m.regex != nil {
		return m.regex.MatchString(value)
	}
	return value != ""
}

// NewRouter creates a new Router.
func NewRouter() *Router {
	return &Router{
		virtualHosts: make(map[string]*VirtualHost),
	}
}

// AddVirtualHost adds a virtual host to the router.
func (r *Router) AddVirtualHost(vh *types.VirtualHost) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	host := &VirtualHost{
		Name:    vh.Name,
		Domains: vh.Domains,
		Routes:  make([]*Route, 0, len(vh.Routes)),
	}

	for _, rc := range vh.Routes {
		route, err := compileRoute(rc)
		if err != nil {
			return err
		}
		host.Routes = append(host.Routes, route)
	}

	// Sort routes by specificity: exact > longest prefix > regex > catch-all.
	// This ensures the most specific route matches first regardless of config order.
	sortRoutesByPrecedence(host.Routes)

	// Register for each domain
	for _, domain := range vh.Domains {
		r.virtualHosts[domain] = host
	}

	// If this includes wildcard "*", set as default
	for _, domain := range vh.Domains {
		if domain == "*" {
			r.defaultHost = host
			break
		}
	}

	return nil
}

// compileRoute compiles a route configuration into a matchable route.
func compileRoute(cfg *types.RouteConfig) (*Route, error) {
	route := &Route{
		Config: cfg,
	}

	// Compile path matcher
	if cfg.Match != nil {
		switch {
		case cfg.Match.PathExact != "":
			route.pathMatcher = &exactMatcher{path: cfg.Match.PathExact}
		case cfg.Match.PathPrefix != "":
			route.pathMatcher = &prefixMatcher{prefix: cfg.Match.PathPrefix}
		case cfg.Match.PathRegex != "":
			regex, err := regexp.Compile(cfg.Match.PathRegex)
			if err != nil {
				return nil, err
			}
			route.pathMatcher = &regexMatcher{regex: regex}
		}

		// Compile header matchers
		for name, value := range cfg.Match.Headers {
			route.headerMatchers = append(route.headerMatchers, headerMatcher{
				name:  name,
				exact: value,
			})
		}
		for name, pattern := range cfg.Match.HeaderRegex {
			regex, err := regexp.Compile(pattern)
			if err != nil {
				return nil, err
			}
			route.headerMatchers = append(route.headerMatchers, headerMatcher{
				name:  name,
				regex: regex,
			})
		}

		// Compile method set
		if len(cfg.Match.Methods) > 0 {
			route.methodSet = make(map[string]struct{})
			for _, m := range cfg.Match.Methods {
				route.methodSet[m] = struct{}{}
			}
		}

		// Compile query parameter regex matchers
		for name, pattern := range cfg.Match.QueryParamRegex {
			regex, err := regexp.Compile(pattern)
			if err != nil {
				return nil, fmt.Errorf("invalid query_param_regex for %q: %w", name, err)
			}
			route.queryParamMatchers = append(route.queryParamMatchers, queryParamMatcher{
				name:  name,
				regex: regex,
			})
		}
	}

	return route, nil
}

// sortRoutesByPrecedence sorts routes so more specific matchers come first:
// exact paths > longer prefix paths > shorter prefix paths > regex > no matcher (catch-all).
func sortRoutesByPrecedence(routes []*Route) {
	sort.SliceStable(routes, func(i, j int) bool {
		return routePrecedence(routes[i]) > routePrecedence(routes[j])
	})
}

// routePrecedence returns a numeric score for route specificity.
// Higher scores match first. Order: exact > regex > longest prefix > catch-all.
func routePrecedence(r *Route) int {
	switch m := r.pathMatcher.(type) {
	case *exactMatcher:
		return 30000 + len(m.path)
	case *regexMatcher:
		return 20000
	case *prefixMatcher:
		return 10000 + len(m.prefix)
	default:
		return 0 // catch-all (no path matcher)
	}
}

// Route finds the matching route for a request.
func (r *Router) Route(req *http.Request) (*types.RouteConfig, *types.RouteAction) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	// Find virtual host by host header
	host := req.Host
	if colonIdx := strings.Index(host, ":"); colonIdx != -1 {
		host = host[:colonIdx]
	}

	vh, ok := r.virtualHosts[host]
	if !ok {
		vh = r.defaultHost
	}
	if vh == nil {
		return nil, nil
	}

	// Find matching route
	for _, route := range vh.Routes {
		if route.matches(req) {
			return route.Config, route.Config.Action
		}
	}

	return nil, nil
}

// matches checks if a request matches this route.
func (route *Route) matches(req *http.Request) bool {
	// Check method
	if route.methodSet != nil {
		if _, ok := route.methodSet[req.Method]; !ok {
			return false
		}
	}

	// Check path
	if route.pathMatcher != nil {
		if !route.pathMatcher.Match(req.URL.Path) {
			return false
		}
	}

	// Check headers
	for _, hm := range route.headerMatchers {
		if !hm.Match(req.Header) {
			return false
		}
	}

	// Check query params (exact match)
	if route.Config.Match != nil && len(route.Config.Match.QueryParams) > 0 {
		query := req.URL.Query()
		for name, value := range route.Config.Match.QueryParams {
			if query.Get(name) != value {
				return false
			}
		}
	}

	// Check query params (regex match)
	if len(route.queryParamMatchers) > 0 {
		query := req.URL.Query()
		for _, qpm := range route.queryParamMatchers {
			if !qpm.regex.MatchString(query.Get(qpm.name)) {
				return false
			}
		}
	}

	return true
}

// RouteAction returns the action for a matched route with weighted cluster selection.
func (r *Router) RouteAction(action *types.RouteAction) string {
	if action == nil {
		return ""
	}

	// If no weighted clusters, return direct cluster
	if len(action.WeightedClusters) == 0 {
		return action.Cluster
	}

	// Select weighted cluster
	return selectWeightedCluster(action.WeightedClusters)
}

// selectWeightedCluster selects a cluster based on weights.
func selectWeightedCluster(clusters []types.WeightedCluster) string {
	if len(clusters) == 0 {
		return ""
	}

	// Calculate total weight
	var totalWeight uint32
	for _, c := range clusters {
		totalWeight += c.Weight
	}

	if totalWeight == 0 {
		// Equal distribution if all weights are 0
		return clusters[rand.Intn(len(clusters))].Name
	}

	// Random selection based on weights
	r := rand.Uint32() % totalWeight
	var cumWeight uint32
	for _, c := range clusters {
		cumWeight += c.Weight
		if r < cumWeight {
			return c.Name
		}
	}

	return clusters[len(clusters)-1].Name
}

// RouteTable provides a thread-safe route table with atomic updates.
type RouteTable struct {
	router atomic.Pointer[Router]
}

// NewRouteTable creates a new RouteTable.
func NewRouteTable() *RouteTable {
	rt := &RouteTable{}
	rt.router.Store(NewRouter())
	return rt
}

// Update atomically updates the route table.
func (rt *RouteTable) Update(virtualHosts []*types.VirtualHost) error {
	newRouter := NewRouter()

	for _, vh := range virtualHosts {
		if err := newRouter.AddVirtualHost(vh); err != nil {
			return err
		}
	}

	rt.router.Store(newRouter)
	return nil
}

// Route finds the matching route for a request.
func (rt *RouteTable) Route(req *http.Request) (*types.RouteConfig, *types.RouteAction) {
	router := rt.router.Load()
	if router == nil {
		return nil, nil
	}
	return router.Route(req)
}

// RouteAction returns the cluster name for an action.
func (rt *RouteTable) RouteAction(action *types.RouteAction) string {
	router := rt.router.Load()
	if router == nil {
		return ""
	}
	return router.RouteAction(action)
}
