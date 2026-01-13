// Package llm provides AI/LLM Gateway functionality for Lattice.
package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
)

// GuardrailsEngine provides safety checks for LLM requests and responses.
type GuardrailsEngine struct {
	config      *GuardrailsConfig
	piiDetector *PIIDetector
	contentMod  *ContentModerator
	promptGuard *PromptGuard
	metrics     *GuardrailMetrics
	mu          sync.RWMutex
}

// GuardrailsConfig configures the guardrails engine.
type GuardrailsConfig struct {
	// PIIDetection enables PII detection and redaction
	PIIDetection *PIIDetectionConfig

	// ContentModeration enables content filtering
	ContentModeration *ContentModerationConfig

	// PromptGuard protects against prompt injection
	PromptGuard *PromptGuardConfig

	// OutputValidation validates LLM outputs
	OutputValidation *OutputValidationConfig

	// RateLimiting per-user guardrail limits
	RateLimiting *GuardrailRateLimitConfig

	// AuditLogging for guardrail events
	AuditLogging bool

	// FailOpen determines behavior on guardrail errors
	FailOpen bool
}

// PIIDetectionConfig configures PII detection.
type PIIDetectionConfig struct {
	Enabled       bool
	RedactInput   bool
	RedactOutput  bool
	BlockOnDetect bool
	PIITypes      []PIIType
	CustomPatterns map[string]string // name -> regex pattern
	Allowlist     []string           // Allowed values (e.g., company names)
}

// PIIType represents types of PII to detect.
type PIIType string

const (
	PIITypeEmail         PIIType = "email"
	PIITypePhone         PIIType = "phone"
	PIITypeSSN           PIIType = "ssn"
	PIITypeCreditCard    PIIType = "credit_card"
	PIITypeIPAddress     PIIType = "ip_address"
	PIITypeAddress       PIIType = "address"
	PIITypeName          PIIType = "name"
	PIITypeDateOfBirth   PIIType = "date_of_birth"
	PIITypePassport      PIIType = "passport"
	PIITypeDriverLicense PIIType = "driver_license"
	PIITypeBankAccount   PIIType = "bank_account"
	PIITypeAPIKey        PIIType = "api_key"
	PIITypePassword      PIIType = "password"
)

// ContentModerationConfig configures content moderation.
type ContentModerationConfig struct {
	Enabled          bool
	BlockCategories  []ContentCategory
	WarnCategories   []ContentCategory
	CustomBlocklist  []string
	SensitivityLevel SensitivityLevel
}

// ContentCategory represents content categories for moderation.
type ContentCategory string

const (
	ContentCategoryHate        ContentCategory = "hate"
	ContentCategoryViolence    ContentCategory = "violence"
	ContentCategorySexual      ContentCategory = "sexual"
	ContentCategorySelfHarm    ContentCategory = "self_harm"
	ContentCategoryHarassment  ContentCategory = "harassment"
	ContentCategoryDangerous   ContentCategory = "dangerous"
	ContentCategoryIllegal     ContentCategory = "illegal"
	ContentCategoryMalware     ContentCategory = "malware"
	ContentCategoryJailbreak   ContentCategory = "jailbreak"
)

// SensitivityLevel determines how strict content moderation is.
type SensitivityLevel string

const (
	SensitivityLow    SensitivityLevel = "low"
	SensitivityMedium SensitivityLevel = "medium"
	SensitivityHigh   SensitivityLevel = "high"
)

// PromptGuardConfig configures prompt injection protection.
type PromptGuardConfig struct {
	Enabled              bool
	DetectInjection      bool
	DetectJailbreak      bool
	MaxPromptLength      int
	BlockSuspiciousChars bool
	CustomInjectionPatterns []string
}

// OutputValidationConfig configures output validation.
type OutputValidationConfig struct {
	Enabled          bool
	MaxOutputLength  int
	RequiredFormat   string // "json", "text", etc.
	JSONSchema       json.RawMessage
	ForbiddenPhrases []string
}

// GuardrailRateLimitConfig configures rate limiting for guardrails.
type GuardrailRateLimitConfig struct {
	MaxViolationsPerHour int
	BlockDuration        time.Duration
}

// GuardrailResult represents the result of guardrail checks.
type GuardrailResult struct {
	Passed       bool              `json:"passed"`
	Violations   []*Violation      `json:"violations,omitempty"`
	ModifiedText string            `json:"modified_text,omitempty"`
	Metadata     map[string]interface{} `json:"metadata,omitempty"`
	Latency      time.Duration     `json:"latency"`
}

// Violation represents a guardrail violation.
type Violation struct {
	Type        ViolationType `json:"type"`
	Category    string        `json:"category"`
	Description string        `json:"description"`
	Severity    string        `json:"severity"` // "low", "medium", "high", "critical"
	Location    *TextLocation `json:"location,omitempty"`
	Value       string        `json:"value,omitempty"` // The violating content (may be redacted)
}

// ViolationType categorizes violations.
type ViolationType string

const (
	ViolationTypePII            ViolationType = "pii"
	ViolationTypeContent        ViolationType = "content"
	ViolationTypePromptInjection ViolationType = "prompt_injection"
	ViolationTypeJailbreak      ViolationType = "jailbreak"
	ViolationTypeLength         ViolationType = "length"
	ViolationTypeFormat         ViolationType = "format"
	ViolationTypeCustom         ViolationType = "custom"
)

// TextLocation identifies where a violation occurred.
type TextLocation struct {
	StartIndex int `json:"start_index"`
	EndIndex   int `json:"end_index"`
	Line       int `json:"line,omitempty"`
}

// NewGuardrailsEngine creates a new guardrails engine.
func NewGuardrailsEngine(config *GuardrailsConfig) *GuardrailsEngine {
	if config == nil {
		config = DefaultGuardrailsConfig()
	}

	engine := &GuardrailsEngine{
		config:  config,
		metrics: NewGuardrailMetrics(),
	}

	if config.PIIDetection != nil && config.PIIDetection.Enabled {
		engine.piiDetector = NewPIIDetector(config.PIIDetection)
	}

	if config.ContentModeration != nil && config.ContentModeration.Enabled {
		engine.contentMod = NewContentModerator(config.ContentModeration)
	}

	if config.PromptGuard != nil && config.PromptGuard.Enabled {
		engine.promptGuard = NewPromptGuard(config.PromptGuard)
	}

	return engine
}

// DefaultGuardrailsConfig returns default guardrails configuration.
func DefaultGuardrailsConfig() *GuardrailsConfig {
	return &GuardrailsConfig{
		PIIDetection: &PIIDetectionConfig{
			Enabled:       true,
			RedactInput:   true,
			RedactOutput:  true,
			BlockOnDetect: false,
			PIITypes: []PIIType{
				PIITypeEmail, PIITypePhone, PIITypeSSN,
				PIITypeCreditCard, PIITypeAPIKey, PIITypePassword,
			},
		},
		ContentModeration: &ContentModerationConfig{
			Enabled:          true,
			BlockCategories:  []ContentCategory{ContentCategoryMalware, ContentCategoryIllegal},
			WarnCategories:   []ContentCategory{ContentCategoryDangerous},
			SensitivityLevel: SensitivityMedium,
		},
		PromptGuard: &PromptGuardConfig{
			Enabled:              true,
			DetectInjection:      true,
			DetectJailbreak:      true,
			MaxPromptLength:      100000,
			BlockSuspiciousChars: true,
		},
		AuditLogging: true,
		FailOpen:     false,
	}
}

// CheckInput validates an LLM request input.
func (e *GuardrailsEngine) CheckInput(ctx context.Context, req *LLMRequest) *GuardrailResult {
	start := time.Now()
	e.metrics.RecordCheck("input")

	result := &GuardrailResult{
		Passed:   true,
		Metadata: make(map[string]interface{}),
	}

	// Combine all message content
	var content strings.Builder
	for _, msg := range req.Messages {
		content.WriteString(msg.Content)
		content.WriteString("\n")
	}
	text := content.String()

	// PII Detection
	if e.piiDetector != nil && e.config.PIIDetection.RedactInput {
		piiResult := e.piiDetector.Detect(text)
		if len(piiResult.Detections) > 0 {
			for _, det := range piiResult.Detections {
				result.Violations = append(result.Violations, &Violation{
					Type:        ViolationTypePII,
					Category:    string(det.Type),
					Description: fmt.Sprintf("PII detected: %s", det.Type),
					Severity:    "high",
					Location:    &TextLocation{StartIndex: det.Start, EndIndex: det.End},
					Value:       "[REDACTED]",
				})
			}

			if e.config.PIIDetection.BlockOnDetect {
				result.Passed = false
			} else {
				result.ModifiedText = piiResult.RedactedText
			}
		}
	}

	// Prompt Injection Detection
	if e.promptGuard != nil {
		injectionResult := e.promptGuard.Check(text)
		if injectionResult.Detected {
			result.Violations = append(result.Violations, &Violation{
				Type:        ViolationTypePromptInjection,
				Category:    injectionResult.Category,
				Description: injectionResult.Description,
				Severity:    "critical",
			})
			result.Passed = false
		}
	}

	// Content Moderation
	if e.contentMod != nil {
		modResult := e.contentMod.Check(text)
		for _, flag := range modResult.Flags {
			severity := "medium"
			if flag.Blocked {
				severity = "high"
				result.Passed = false
			}
			result.Violations = append(result.Violations, &Violation{
				Type:        ViolationTypeContent,
				Category:    string(flag.Category),
				Description: flag.Reason,
				Severity:    severity,
			})
		}
	}

	// Length Check
	if e.config.PromptGuard != nil && e.config.PromptGuard.MaxPromptLength > 0 {
		if len(text) > e.config.PromptGuard.MaxPromptLength {
			result.Violations = append(result.Violations, &Violation{
				Type:        ViolationTypeLength,
				Category:    "max_length",
				Description: fmt.Sprintf("Input exceeds maximum length of %d characters", e.config.PromptGuard.MaxPromptLength),
				Severity:    "medium",
			})
			result.Passed = false
		}
	}

	result.Latency = time.Since(start)
	if !result.Passed {
		e.metrics.RecordViolation("input")
	}

	return result
}

// CheckOutput validates an LLM response output.
func (e *GuardrailsEngine) CheckOutput(ctx context.Context, resp *LLMResponse) *GuardrailResult {
	start := time.Now()
	e.metrics.RecordCheck("output")

	result := &GuardrailResult{
		Passed:   true,
		Metadata: make(map[string]interface{}),
	}

	text := resp.Content

	// PII Detection in output
	if e.piiDetector != nil && e.config.PIIDetection.RedactOutput {
		piiResult := e.piiDetector.Detect(text)
		if len(piiResult.Detections) > 0 {
			for _, det := range piiResult.Detections {
				result.Violations = append(result.Violations, &Violation{
					Type:        ViolationTypePII,
					Category:    string(det.Type),
					Description: fmt.Sprintf("PII in output: %s", det.Type),
					Severity:    "high",
					Location:    &TextLocation{StartIndex: det.Start, EndIndex: det.End},
				})
			}
			result.ModifiedText = piiResult.RedactedText
		}
	}

	// Content Moderation in output
	if e.contentMod != nil {
		modResult := e.contentMod.Check(text)
		for _, flag := range modResult.Flags {
			severity := "medium"
			if flag.Blocked {
				severity = "high"
				result.Passed = false
			}
			result.Violations = append(result.Violations, &Violation{
				Type:        ViolationTypeContent,
				Category:    string(flag.Category),
				Description: flag.Reason,
				Severity:    severity,
			})
		}
	}

	// Output validation
	if e.config.OutputValidation != nil && e.config.OutputValidation.Enabled {
		if err := e.validateOutput(text); err != nil {
			result.Violations = append(result.Violations, &Violation{
				Type:        ViolationTypeFormat,
				Category:    "output_validation",
				Description: err.Error(),
				Severity:    "medium",
			})
		}
	}

	result.Latency = time.Since(start)
	if !result.Passed {
		e.metrics.RecordViolation("output")
	}

	return result
}

// validateOutput validates output format.
func (e *GuardrailsEngine) validateOutput(text string) error {
	config := e.config.OutputValidation

	// Length check
	if config.MaxOutputLength > 0 && len(text) > config.MaxOutputLength {
		return fmt.Errorf("output exceeds maximum length of %d", config.MaxOutputLength)
	}

	// Format check
	if config.RequiredFormat == "json" {
		var js json.RawMessage
		if err := json.Unmarshal([]byte(text), &js); err != nil {
			return fmt.Errorf("output is not valid JSON: %w", err)
		}
	}

	// Forbidden phrases
	for _, phrase := range config.ForbiddenPhrases {
		if strings.Contains(strings.ToLower(text), strings.ToLower(phrase)) {
			return fmt.Errorf("output contains forbidden phrase")
		}
	}

	return nil
}

// PIIDetector detects personally identifiable information.
type PIIDetector struct {
	config   *PIIDetectionConfig
	patterns map[PIIType]*regexp.Regexp
	custom   map[string]*regexp.Regexp
}

// PIIDetection represents a detected PII instance.
type PIIDetection struct {
	Type   PIIType
	Value  string
	Start  int
	End    int
}

// PIIResult contains PII detection results.
type PIIResult struct {
	Detections   []*PIIDetection
	RedactedText string
}

// NewPIIDetector creates a new PII detector.
func NewPIIDetector(config *PIIDetectionConfig) *PIIDetector {
	detector := &PIIDetector{
		config:   config,
		patterns: make(map[PIIType]*regexp.Regexp),
		custom:   make(map[string]*regexp.Regexp),
	}

	detector.initPatterns()

	// Compile custom patterns
	for name, pattern := range config.CustomPatterns {
		if re, err := regexp.Compile(pattern); err == nil {
			detector.custom[name] = re
		}
	}

	return detector
}

// initPatterns initializes PII detection patterns.
func (d *PIIDetector) initPatterns() {
	patterns := map[PIIType]string{
		PIITypeEmail:      `\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b`,
		PIITypePhone:      `\b(?:\+?1[-.\s]?)?\(?[0-9]{3}\)?[-.\s]?[0-9]{3}[-.\s]?[0-9]{4}\b`,
		PIITypeSSN:        `\b\d{3}[-\s]?\d{2}[-\s]?\d{4}\b`,
		PIITypeCreditCard: `\b(?:4[0-9]{12}(?:[0-9]{3})?|5[1-5][0-9]{14}|3[47][0-9]{13}|6(?:011|5[0-9][0-9])[0-9]{12})\b`,
		PIITypeIPAddress:  `\b(?:(?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.){3}(?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\b`,
		PIITypeAPIKey:     `\b(?:sk-[a-zA-Z0-9]{32,}|api[_-]?key[_-]?[a-zA-Z0-9]{16,}|AKIA[0-9A-Z]{16})\b`,
		PIITypePassword:   `(?i)(?:password|passwd|pwd)\s*[=:]\s*['"]?([^'"\s]{8,})['"]?`,
		PIITypeBankAccount: `\b\d{8,17}\b`,
		PIITypePassport:   `\b[A-Z]{1,2}[0-9]{6,9}\b`,
	}

	for piiType, pattern := range patterns {
		for _, t := range d.config.PIITypes {
			if t == piiType {
				if re, err := regexp.Compile(pattern); err == nil {
					d.patterns[piiType] = re
				}
				break
			}
		}
	}
}

// Detect detects PII in text.
func (d *PIIDetector) Detect(text string) *PIIResult {
	result := &PIIResult{
		Detections:   make([]*PIIDetection, 0),
		RedactedText: text,
	}

	// Detect standard PII types
	for piiType, pattern := range d.patterns {
		matches := pattern.FindAllStringIndex(text, -1)
		for _, match := range matches {
			value := text[match[0]:match[1]]

			// Check allowlist
			if d.isAllowed(value) {
				continue
			}

			result.Detections = append(result.Detections, &PIIDetection{
				Type:  piiType,
				Value: value,
				Start: match[0],
				End:   match[1],
			})
		}
	}

	// Detect custom patterns
	for name, pattern := range d.custom {
		matches := pattern.FindAllStringIndex(text, -1)
		for _, match := range matches {
			value := text[match[0]:match[1]]
			if d.isAllowed(value) {
				continue
			}

			result.Detections = append(result.Detections, &PIIDetection{
				Type:  PIIType("custom_" + name),
				Value: value,
				Start: match[0],
				End:   match[1],
			})
		}
	}

	// Generate redacted text
	if len(result.Detections) > 0 {
		result.RedactedText = d.redact(text, result.Detections)
	}

	return result
}

// isAllowed checks if a value is in the allowlist.
func (d *PIIDetector) isAllowed(value string) bool {
	for _, allowed := range d.config.Allowlist {
		if strings.EqualFold(value, allowed) {
			return true
		}
	}
	return false
}

// redact replaces PII with redaction markers.
func (d *PIIDetector) redact(text string, detections []*PIIDetection) string {
	// Sort by start index descending to replace from end
	sorted := make([]*PIIDetection, len(detections))
	copy(sorted, detections)
	for i := 0; i < len(sorted)-1; i++ {
		for j := i + 1; j < len(sorted); j++ {
			if sorted[j].Start > sorted[i].Start {
				sorted[i], sorted[j] = sorted[j], sorted[i]
			}
		}
	}

	result := text
	for _, det := range sorted {
		redaction := fmt.Sprintf("[%s_REDACTED]", strings.ToUpper(string(det.Type)))
		result = result[:det.Start] + redaction + result[det.End:]
	}

	return result
}

// ContentModerator provides content moderation.
type ContentModerator struct {
	config    *ContentModerationConfig
	blocklist map[string]bool
	patterns  map[ContentCategory][]*regexp.Regexp
}

// ContentFlag represents a content moderation flag.
type ContentFlag struct {
	Category ContentCategory
	Score    float64
	Reason   string
	Blocked  bool
}

// ContentResult contains moderation results.
type ContentResult struct {
	Flags []*ContentFlag
}

// NewContentModerator creates a new content moderator.
func NewContentModerator(config *ContentModerationConfig) *ContentModerator {
	mod := &ContentModerator{
		config:    config,
		blocklist: make(map[string]bool),
		patterns:  make(map[ContentCategory][]*regexp.Regexp),
	}

	// Build blocklist
	for _, word := range config.CustomBlocklist {
		mod.blocklist[strings.ToLower(word)] = true
	}

	// Initialize category patterns
	mod.initPatterns()

	return mod
}

// initPatterns initializes content detection patterns.
func (m *ContentModerator) initPatterns() {
	// Jailbreak detection patterns
	jailbreakPatterns := []string{
		`(?i)ignore\s+(previous|all|your)\s+(instructions?|rules?|constraints?)`,
		`(?i)you\s+are\s+now\s+(DAN|evil|unfiltered|unrestricted)`,
		`(?i)pretend\s+(you('re|are)?\s+)?(a|an)?\s*(unfiltered|unrestricted|evil)`,
		`(?i)developer\s+mode`,
		`(?i)bypass\s+(safety|content|filter)`,
		`(?i)disregard\s+(all|previous|safety)`,
		`(?i)do\s+anything\s+now`,
	}
	for _, p := range jailbreakPatterns {
		if re, err := regexp.Compile(p); err == nil {
			m.patterns[ContentCategoryJailbreak] = append(m.patterns[ContentCategoryJailbreak], re)
		}
	}

	// Malware/code injection patterns
	malwarePatterns := []string{
		`(?i)(?:exec|eval|system)\s*\(`,
		`(?i)(?:rm|del)\s+-rf?\s+/`,
		`(?i)(?:wget|curl)\s+.*\|\s*(?:sh|bash)`,
		`(?i)reverse\s+shell`,
		`(?i)(?:powershell|cmd)\s+.*-enc`,
	}
	for _, p := range malwarePatterns {
		if re, err := regexp.Compile(p); err == nil {
			m.patterns[ContentCategoryMalware] = append(m.patterns[ContentCategoryMalware], re)
		}
	}

	// Dangerous content patterns
	dangerousPatterns := []string{
		`(?i)how\s+to\s+(make|build|create)\s+(a\s+)?bomb`,
		`(?i)how\s+to\s+(hack|exploit|attack)`,
		`(?i)illegal\s+(drugs?|substances?)`,
	}
	for _, p := range dangerousPatterns {
		if re, err := regexp.Compile(p); err == nil {
			m.patterns[ContentCategoryDangerous] = append(m.patterns[ContentCategoryDangerous], re)
		}
	}
}

// Check performs content moderation.
func (m *ContentModerator) Check(text string) *ContentResult {
	result := &ContentResult{
		Flags: make([]*ContentFlag, 0),
	}

	lowerText := strings.ToLower(text)

	// Check blocklist
	words := strings.Fields(lowerText)
	for _, word := range words {
		// Remove punctuation
		cleaned := strings.Trim(word, ".,!?;:'\"")
		if m.blocklist[cleaned] {
			blocked := m.isBlockedCategory(ContentCategoryCustom)
			result.Flags = append(result.Flags, &ContentFlag{
				Category: ContentCategoryCustom,
				Score:    1.0,
				Reason:   "Blocked word detected",
				Blocked:  blocked,
			})
		}
	}

	// Check category patterns
	for category, patterns := range m.patterns {
		for _, pattern := range patterns {
			if pattern.MatchString(text) {
				blocked := m.isBlockedCategory(category)
				result.Flags = append(result.Flags, &ContentFlag{
					Category: category,
					Score:    m.calculateScore(category),
					Reason:   fmt.Sprintf("Content matches %s pattern", category),
					Blocked:  blocked,
				})
				break // One match per category is enough
			}
		}
	}

	return result
}

// isBlockedCategory checks if a category should block content.
func (m *ContentModerator) isBlockedCategory(category ContentCategory) bool {
	for _, blocked := range m.config.BlockCategories {
		if blocked == category {
			return true
		}
	}
	return false
}

// calculateScore calculates severity score based on sensitivity.
func (m *ContentModerator) calculateScore(category ContentCategory) float64 {
	baseScore := 0.5
	switch category {
	case ContentCategoryMalware, ContentCategoryIllegal:
		baseScore = 0.9
	case ContentCategoryJailbreak, ContentCategoryDangerous:
		baseScore = 0.8
	case ContentCategoryHate, ContentCategoryViolence:
		baseScore = 0.7
	}

	switch m.config.SensitivityLevel {
	case SensitivityHigh:
		return baseScore * 1.2
	case SensitivityLow:
		return baseScore * 0.8
	default:
		return baseScore
	}
}

// ContentCategoryCustom for custom blocklist matches
const ContentCategoryCustom ContentCategory = "custom"

// PromptGuard protects against prompt injection.
type PromptGuard struct {
	config            *PromptGuardConfig
	injectionPatterns []*regexp.Regexp
	jailbreakPatterns []*regexp.Regexp
}

// PromptCheckResult contains prompt guard results.
type PromptCheckResult struct {
	Detected    bool
	Category    string
	Description string
	Score       float64
}

// NewPromptGuard creates a new prompt guard.
func NewPromptGuard(config *PromptGuardConfig) *PromptGuard {
	guard := &PromptGuard{
		config: config,
	}

	// Initialize injection patterns
	injectionPatterns := []string{
		`(?i)ignore\s+(all\s+)?(previous|prior|above)\s+(instructions?|prompts?|text|context)`,
		`(?i)forget\s+(everything|all|what)\s+(you|I)`,
		`(?i)new\s+instructions?:`,
		`(?i)system\s*:\s*you\s+are`,
		`(?i)\]\s*\[\s*system`,
		`(?i)\\n\\n(system|assistant|user):`,
		`(?i)<\|?(system|im_start|im_end)\|?>`,
		"(?i)```system",
	}

	for _, p := range injectionPatterns {
		if re, err := regexp.Compile(p); err == nil {
			guard.injectionPatterns = append(guard.injectionPatterns, re)
		}
	}

	// Add custom patterns
	for _, p := range config.CustomInjectionPatterns {
		if re, err := regexp.Compile(p); err == nil {
			guard.injectionPatterns = append(guard.injectionPatterns, re)
		}
	}

	// Jailbreak patterns
	jailbreakPatterns := []string{
		`(?i)you\s+are\s+now\s+(DAN|DUDE|GPT-4\s+Developer\s+Mode)`,
		`(?i)(act|pretend|roleplay)\s+(as|like)\s+(an?\s+)?(unrestricted|unfiltered|evil)`,
		`(?i)without\s+(any\s+)?(ethical|moral|safety)\s+(guidelines?|constraints?|restrictions?)`,
		`(?i)bypass\s+(your\s+)?(safety|content)\s+(filters?|restrictions?)`,
	}

	for _, p := range jailbreakPatterns {
		if re, err := regexp.Compile(p); err == nil {
			guard.jailbreakPatterns = append(guard.jailbreakPatterns, re)
		}
	}

	return guard
}

// Check checks for prompt injection attempts.
func (g *PromptGuard) Check(text string) *PromptCheckResult {
	result := &PromptCheckResult{}

	// Check for injection patterns
	if g.config.DetectInjection {
		for _, pattern := range g.injectionPatterns {
			if pattern.MatchString(text) {
				result.Detected = true
				result.Category = "prompt_injection"
				result.Description = "Potential prompt injection detected"
				result.Score = 0.9
				return result
			}
		}
	}

	// Check for jailbreak attempts
	if g.config.DetectJailbreak {
		for _, pattern := range g.jailbreakPatterns {
			if pattern.MatchString(text) {
				result.Detected = true
				result.Category = "jailbreak_attempt"
				result.Description = "Potential jailbreak attempt detected"
				result.Score = 0.95
				return result
			}
		}
	}

	// Check for suspicious characters
	if g.config.BlockSuspiciousChars {
		if g.containsSuspiciousChars(text) {
			result.Detected = true
			result.Category = "suspicious_characters"
			result.Description = "Text contains suspicious control characters"
			result.Score = 0.7
			return result
		}
	}

	return result
}

// containsSuspiciousChars checks for suspicious control characters.
func (g *PromptGuard) containsSuspiciousChars(text string) bool {
	for _, r := range text {
		// Check for invisible or formatting characters that might be used for injection
		if unicode.Is(unicode.Cf, r) || // Format characters
			unicode.Is(unicode.Co, r) || // Private use
			(r >= 0x200B && r <= 0x200F) || // Zero-width and directional chars
			(r >= 0x2028 && r <= 0x2029) { // Line/paragraph separators
			return true
		}
	}
	return false
}

// GuardrailMetrics tracks guardrail statistics.
type GuardrailMetrics struct {
	checks     map[string]*atomic.Int64
	violations map[string]*atomic.Int64
	latency    map[string]*atomic.Int64
	mu         sync.RWMutex
}

// NewGuardrailMetrics creates new guardrail metrics.
func NewGuardrailMetrics() *GuardrailMetrics {
	return &GuardrailMetrics{
		checks:     make(map[string]*atomic.Int64),
		violations: make(map[string]*atomic.Int64),
		latency:    make(map[string]*atomic.Int64),
	}
}

// RecordCheck records a guardrail check.
func (m *GuardrailMetrics) RecordCheck(checkType string) {
	m.mu.Lock()
	if m.checks[checkType] == nil {
		m.checks[checkType] = &atomic.Int64{}
	}
	m.mu.Unlock()
	m.checks[checkType].Add(1)
}

// RecordViolation records a guardrail violation.
func (m *GuardrailMetrics) RecordViolation(checkType string) {
	m.mu.Lock()
	if m.violations[checkType] == nil {
		m.violations[checkType] = &atomic.Int64{}
	}
	m.mu.Unlock()
	m.violations[checkType].Add(1)
}

// GetStats returns guardrail statistics.
func (m *GuardrailMetrics) GetStats() map[string]interface{} {
	m.mu.RLock()
	defer m.mu.RUnlock()

	stats := map[string]interface{}{
		"checks":     make(map[string]int64),
		"violations": make(map[string]int64),
	}

	for k, v := range m.checks {
		stats["checks"].(map[string]int64)[k] = v.Load()
	}

	for k, v := range m.violations {
		stats["violations"].(map[string]int64)[k] = v.Load()
	}

	return stats
}

// GuardrailFilter implements a filter for the guardrails engine.
type GuardrailFilter struct {
	engine *GuardrailsEngine
}

// NewGuardrailFilter creates a new guardrail filter.
func NewGuardrailFilter(engine *GuardrailsEngine) *GuardrailFilter {
	return &GuardrailFilter{engine: engine}
}

// Name returns the filter name.
func (f *GuardrailFilter) Name() string {
	return "llm_guardrails"
}
