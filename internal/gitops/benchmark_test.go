package gitops

import (
	"context"
	"testing"
	"time"
)

// BenchmarkDriftDetection benchmarks drift detection performance.
func BenchmarkDriftDetection(b *testing.B) {
	detector := NewDriftDetector(&DriftDetectorConfig{
		CheckInterval:  30 * time.Second,
		AlertThreshold: 0.05,
		AutoRemediate:  false,
		CompareMode:    CompareModeStrict,
	})

	desired := map[string]interface{}{
		"node": map[string]interface{}{
			"id":      "test-node",
			"cluster": "test-cluster",
		},
		"admin": map[string]interface{}{
			"address": ":15000",
		},
		"static_resources": map[string]interface{}{
			"listeners": []interface{}{
				map[string]interface{}{
					"name":    "http",
					"address": "0.0.0.0:8080",
				},
			},
		},
	}

	actual := map[string]interface{}{
		"node": map[string]interface{}{
			"id":      "test-node-modified",
			"cluster": "test-cluster",
		},
		"admin": map[string]interface{}{
			"address": ":15000",
		},
		"static_resources": map[string]interface{}{
			"listeners": []interface{}{
				map[string]interface{}{
					"name":    "http",
					"address": "0.0.0.0:8080",
				},
			},
		},
	}

	detector.SetDesiredState(desired, "test")
	detector.SetActualState(actual, "actual")

	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		detector.CheckDrift(ctx)
	}
}

// BenchmarkDriftDetection_Parallel benchmarks concurrent drift detection.
func BenchmarkDriftDetection_Parallel(b *testing.B) {
	detector := NewDriftDetector(&DriftDetectorConfig{
		CheckInterval:  30 * time.Second,
		AlertThreshold: 0.05,
		AutoRemediate:  false,
		CompareMode:    CompareModeStrict,
	})

	desired := map[string]interface{}{
		"node": map[string]interface{}{
			"id":      "test-node",
			"cluster": "test-cluster",
		},
	}

	actual := map[string]interface{}{
		"node": map[string]interface{}{
			"id":      "test-node-modified",
			"cluster": "test-cluster",
		},
	}

	detector.SetDesiredState(desired, "test")
	detector.SetActualState(actual, "actual")

	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			detector.CheckDrift(ctx)
		}
	})
}

// BenchmarkConfigValidation benchmarks configuration validation.
func BenchmarkConfigValidation(b *testing.B) {
	validator := NewConfigValidator()

	config := map[string]interface{}{
		"node": map[string]interface{}{
			"id":      "test-node",
			"cluster": "test-cluster",
		},
		"admin": map[string]interface{}{
			"address": ":15000",
		},
		"static_resources": map[string]interface{}{
			"listeners": []interface{}{
				map[string]interface{}{
					"name":    "http",
					"address": "0.0.0.0:8080",
				},
			},
			"clusters": []interface{}{
				map[string]interface{}{
					"name": "backend",
				},
			},
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		validator.Validate(config)
	}
}

// BenchmarkDeepMerge benchmarks configuration deep merging.
func BenchmarkDeepMerge(b *testing.B) {
	base := map[string]interface{}{
		"node": map[string]interface{}{
			"id":      "test-node",
			"cluster": "test-cluster",
		},
		"admin": map[string]interface{}{
			"address": ":15000",
		},
	}

	overlay := map[string]interface{}{
		"node": map[string]interface{}{
			"zone": "us-west-2a",
		},
		"tracing": map[string]interface{}{
			"enabled": true,
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		deepMerge(base, overlay)
	}
}

// BenchmarkHashConfig benchmarks configuration hashing.
func BenchmarkHashConfig(b *testing.B) {
	config := map[string]interface{}{
		"node": map[string]interface{}{
			"id":      "test-node",
			"cluster": "test-cluster",
		},
		"admin": map[string]interface{}{
			"address": ":15000",
		},
		"static_resources": map[string]interface{}{
			"listeners": []interface{}{
				map[string]interface{}{
					"name":    "http",
					"address": "0.0.0.0:8080",
				},
			},
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		hashConfig(config)
	}
}

// BenchmarkDriftScoreCalculation benchmarks drift score calculation.
func BenchmarkDriftScoreCalculation(b *testing.B) {
	detector := NewDriftDetector(&DriftDetectorConfig{
		CompareMode: CompareModeStrict,
	})

	diffs := []*ConfigDiff{
		{Path: "node.id", Severity: DiffSeverityHigh},
		{Path: "admin.port", Severity: DiffSeverityMedium},
		{Path: "tracing.enabled", Severity: DiffSeverityLow},
		{Path: "security.key", Severity: DiffSeverityCritical},
		{Path: "logging.level", Severity: DiffSeverityInfo},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		detector.calculateDriftScore(diffs)
	}
}

// BenchmarkPathMatching benchmarks path pattern matching.
func BenchmarkPathMatching(b *testing.B) {
	paths := []string{
		"node.id",
		"admin.address",
		"static_resources.listeners.0.name",
		"tls.certificates.0.key",
		"security.auth.providers.0.type",
	}

	patterns := []string{
		"tls.*",
		"security.*",
		"metadata.timestamp",
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		path := paths[i%len(paths)]
		for _, pattern := range patterns {
			pathMatches(path, pattern)
		}
	}
}

// BenchmarkComputeDiffs benchmarks diff computation between configs.
func BenchmarkComputeDiffs(b *testing.B) {
	detector := NewDriftDetector(&DriftDetectorConfig{
		CompareMode: CompareModeStrict,
	})

	desired := map[string]interface{}{
		"a": map[string]interface{}{
			"b": map[string]interface{}{
				"c": "value1",
				"d": "value2",
			},
			"e": "value3",
		},
		"f": "value4",
		"g": []interface{}{"item1", "item2"},
	}

	actual := map[string]interface{}{
		"a": map[string]interface{}{
			"b": map[string]interface{}{
				"c": "modified",
				"d": "value2",
			},
			"e": "value3",
		},
		"f": "value4",
		"h": "new_value",
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		detector.computeDiffs("", desired, actual)
	}
}

// BenchmarkSyncMetricsRecording benchmarks metrics recording.
func BenchmarkSyncMetricsRecording(b *testing.B) {
	metrics := NewSyncMetrics()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		metrics.RecordSyncStart()
		metrics.RecordSyncComplete(100 * time.Millisecond)
	}
}

// BenchmarkDriftMetricsRecording benchmarks drift metrics recording.
func BenchmarkDriftMetricsRecording(b *testing.B) {
	metrics := NewDriftMetrics()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		metrics.RecordCheck()
		metrics.RecordDrift(5)
	}
}
