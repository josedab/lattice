package graphql

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// QueryAnalyzer analyzes GraphQL queries for performance issues like N+1 patterns.
type QueryAnalyzer struct {
	config   *AnalyzerConfig
	detector *NPlusOneDetector
	stats    *AnalyzerStats
	mu       sync.RWMutex
}

// AnalyzerConfig configures the query analyzer.
type AnalyzerConfig struct {
	// EnableNPlusOneDetection enables N+1 query detection.
	EnableNPlusOneDetection bool
	// NPlusOneThreshold is the minimum repeated field count to flag N+1.
	NPlusOneThreshold int
	// EnableQueryOptimization enables automatic query optimization.
	EnableQueryOptimization bool
	// MaxQueryDepth limits query depth for analysis.
	MaxQueryDepth int
	// TrackFieldUsage enables field-level usage tracking.
	TrackFieldUsage bool
}

// DefaultAnalyzerConfig returns default analyzer configuration.
func DefaultAnalyzerConfig() *AnalyzerConfig {
	return &AnalyzerConfig{
		EnableNPlusOneDetection: true,
		NPlusOneThreshold:      3,
		EnableQueryOptimization: true,
		MaxQueryDepth:           15,
		TrackFieldUsage:         true,
	}
}

// AnalyzerStats tracks analyzer statistics.
type AnalyzerStats struct {
	QueriesAnalyzed   atomic.Int64
	NPlusOneDetected  atomic.Int64
	QueriesOptimized  atomic.Int64
	FieldsTracked     atomic.Int64
}

// NPlusOneDetector detects N+1 query patterns.
type NPlusOneDetector struct {
	config        *AnalyzerConfig
	patterns      map[string]*NPlusOnePattern
	fieldAccess   map[string]*FieldAccessLog
	mu            sync.Mutex
}

// NPlusOnePattern represents a detected N+1 pattern.
type NPlusOnePattern struct {
	ParentType    string    `json:"parent_type"`
	ParentField   string    `json:"parent_field"`
	ChildType     string    `json:"child_type"`
	ChildField    string    `json:"child_field"`
	Count         int       `json:"count"`
	DetectedAt    time.Time `json:"detected_at"`
	Severity      string    `json:"severity"`
	Suggestion    string    `json:"suggestion"`
}

// FieldAccessLog tracks field-level access patterns.
type FieldAccessLog struct {
	TypeName      string
	FieldName     string
	AccessCount   int64
	InListContext int64 // how many times accessed within a list resolution
	AvgBatchSize  float64
	LastAccessed  time.Time
}

// QueryAnalysis is the result of analyzing a query.
type QueryAnalysis struct {
	Query              string              `json:"query"`
	Depth              int                 `json:"depth"`
	Complexity         int                 `json:"complexity"`
	FieldCount         int                 `json:"field_count"`
	NPlusOneRisks      []NPlusOneRisk      `json:"n_plus_one_risks,omitempty"`
	Optimizations      []QueryOptimization `json:"optimizations,omitempty"`
	EstimatedCost      float64             `json:"estimated_cost"`
	SubgraphsRequired  []string            `json:"subgraphs_required,omitempty"`
}

// NPlusOneRisk represents a potential N+1 query risk.
type NPlusOneRisk struct {
	Path       string `json:"path"`
	ParentType string `json:"parent_type"`
	FieldName  string `json:"field_name"`
	Risk       string `json:"risk"`       // "high", "medium", "low"
	Suggestion string `json:"suggestion"`
}

// QueryOptimization represents a suggested query optimization.
type QueryOptimization struct {
	Type        string `json:"type"`
	Description string `json:"description"`
	Impact      string `json:"impact"` // "high", "medium", "low"
}

// NewQueryAnalyzer creates a new query analyzer.
func NewQueryAnalyzer(config *AnalyzerConfig) *QueryAnalyzer {
	if config == nil {
		config = DefaultAnalyzerConfig()
	}
	return &QueryAnalyzer{
		config: config,
		detector: &NPlusOneDetector{
			config:      config,
			patterns:    make(map[string]*NPlusOnePattern),
			fieldAccess: make(map[string]*FieldAccessLog),
		},
		stats: &AnalyzerStats{},
	}
}

// Analyze analyzes a GraphQL query for performance issues.
func (qa *QueryAnalyzer) Analyze(query string) *QueryAnalysis {
	qa.stats.QueriesAnalyzed.Add(1)

	analysis := &QueryAnalysis{
		Query: query,
	}

	// Parse query structure
	fields := analyzeQueryFields(query)
	analysis.FieldCount = len(fields)
	analysis.Depth = calculateFieldDepth(query)
	analysis.Complexity = estimateComplexity(fields)

	// Detect N+1 risks
	if qa.config.EnableNPlusOneDetection {
		analysis.NPlusOneRisks = qa.detectNPlusOneRisks(fields)
		if len(analysis.NPlusOneRisks) > 0 {
			qa.stats.NPlusOneDetected.Add(1)
		}
	}

	// Suggest optimizations
	if qa.config.EnableQueryOptimization {
		analysis.Optimizations = qa.suggestOptimizations(query, fields, analysis)
		if len(analysis.Optimizations) > 0 {
			qa.stats.QueriesOptimized.Add(1)
		}
	}

	// Estimate cost
	analysis.EstimatedCost = float64(analysis.FieldCount) * float64(analysis.Depth) * 0.1

	return analysis
}

// RecordFieldAccess records a field access for N+1 pattern detection.
func (qa *QueryAnalyzer) RecordFieldAccess(typeName, fieldName string, inList bool) {
	qa.detector.mu.Lock()
	defer qa.detector.mu.Unlock()

	key := fmt.Sprintf("%s.%s", typeName, fieldName)
	log, ok := qa.detector.fieldAccess[key]
	if !ok {
		log = &FieldAccessLog{
			TypeName:  typeName,
			FieldName: fieldName,
		}
		qa.detector.fieldAccess[key] = log
	}

	log.AccessCount++
	log.LastAccessed = time.Now()
	if inList {
		log.InListContext++
	}
	qa.stats.FieldsTracked.Add(1)
}

// GetNPlusOnePatterns returns detected N+1 patterns.
func (qa *QueryAnalyzer) GetNPlusOnePatterns() []*NPlusOnePattern {
	qa.detector.mu.Lock()
	defer qa.detector.mu.Unlock()

	result := make([]*NPlusOnePattern, 0, len(qa.detector.patterns))
	for _, p := range qa.detector.patterns {
		result = append(result, p)
	}
	return result
}

// GetStats returns analyzer statistics.
func (qa *QueryAnalyzer) GetStats() map[string]int64 {
	return map[string]int64{
		"queries_analyzed":    qa.stats.QueriesAnalyzed.Load(),
		"n_plus_one_detected": qa.stats.NPlusOneDetected.Load(),
		"queries_optimized":   qa.stats.QueriesOptimized.Load(),
		"fields_tracked":      qa.stats.FieldsTracked.Load(),
	}
}

func (qa *QueryAnalyzer) detectNPlusOneRisks(fields []queryField) []NPlusOneRisk {
	var risks []NPlusOneRisk

	for _, field := range fields {
		if field.isList && len(field.children) > 0 {
			for _, child := range field.children {
				if child.isResolver {
					risk := NPlusOneRisk{
						Path:       fmt.Sprintf("%s.%s", field.name, child.name),
						ParentType: field.typeName,
						FieldName:  child.name,
						Risk:       "high",
						Suggestion: fmt.Sprintf("Use DataLoader to batch '%s' resolution within '%s'", child.name, field.name),
					}
					risks = append(risks, risk)
				}
			}
		}
	}

	return risks
}

func (qa *QueryAnalyzer) suggestOptimizations(query string, fields []queryField, analysis *QueryAnalysis) []QueryOptimization {
	var opts []QueryOptimization

	// Deep query optimization
	if analysis.Depth > 5 {
		opts = append(opts, QueryOptimization{
			Type:        "reduce_depth",
			Description: fmt.Sprintf("Query depth is %d; consider reducing to ≤5 for better performance", analysis.Depth),
			Impact:      "medium",
		})
	}

	// Large field count optimization
	if analysis.FieldCount > 20 {
		opts = append(opts, QueryOptimization{
			Type:        "reduce_fields",
			Description: fmt.Sprintf("Query requests %d fields; consider splitting into smaller queries", analysis.FieldCount),
			Impact:      "medium",
		})
	}

	// Fragment usage
	if !strings.Contains(query, "fragment") && analysis.FieldCount > 10 {
		opts = append(opts, QueryOptimization{
			Type:        "use_fragments",
			Description: "Use fragments to reduce query size and enable caching",
			Impact:      "low",
		})
	}

	// N+1 prevention
	for _, risk := range analysis.NPlusOneRisks {
		if risk.Risk == "high" {
			opts = append(opts, QueryOptimization{
				Type:        "dataloader",
				Description: fmt.Sprintf("Add DataLoader for %s to prevent N+1 queries", risk.Path),
				Impact:      "high",
			})
		}
	}

	// Persisted query suggestion
	if len(query) > 1000 {
		opts = append(opts, QueryOptimization{
			Type:        "persisted_query",
			Description: "Query is large; use Automatic Persisted Queries (APQ) to reduce bandwidth",
			Impact:      "low",
		})
	}

	return opts
}

type queryField struct {
	name       string
	typeName   string
	isList     bool
	isResolver bool
	children   []queryField
	depth      int
}

// analyzeQueryFields extracts fields from a GraphQL query string for analysis.
func analyzeQueryFields(query string) []queryField {
	var fields []queryField
	depth := 0
	lines := strings.Split(query, "\n")

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}

		if strings.Contains(trimmed, "{") {
			depth++
		}
		if strings.Contains(trimmed, "}") {
			depth--
			continue
		}

		// Extract field name
		fieldName := strings.TrimSpace(strings.Split(trimmed, "(")[0])
		fieldName = strings.TrimSpace(strings.Split(fieldName, "{")[0])
		fieldName = strings.TrimSpace(strings.Split(fieldName, ":")[0])

		if fieldName != "" && !strings.HasPrefix(fieldName, "query") &&
			!strings.HasPrefix(fieldName, "mutation") &&
			!strings.HasPrefix(fieldName, "subscription") &&
			fieldName != "}" && fieldName != "{" {
			fields = append(fields, queryField{
				name:  fieldName,
				depth: depth,
			})
		}
	}

	return fields
}

func calculateFieldDepth(query string) int {
	maxDepth := 0
	current := 0
	for _, ch := range query {
		switch ch {
		case '{':
			current++
			if current > maxDepth {
				maxDepth = current
			}
		case '}':
			current--
		}
	}
	return maxDepth
}

func estimateComplexity(fields []queryField) int {
	if len(fields) == 0 {
		return 0
	}
	// Simple complexity: fields * max depth factor
	maxDepth := 0
	for _, f := range fields {
		if f.depth > maxDepth {
			maxDepth = f.depth
		}
	}
	return len(fields) * (maxDepth + 1)
}
