package ratelimit

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestRedisStore_Get(t *testing.T) {
	client := NewMockRedisClient()
	store := NewRedisStore(client, nil)
	ctx := context.Background()

	// Get non-existent key
	count, err := store.Get(ctx, "test-key")
	if err != nil {
		t.Errorf("expected no error for non-existent key, got %v", err)
	}
	if count != 0 {
		t.Errorf("expected count 0 for non-existent key, got %d", count)
	}

	// Set a value and get it
	err = store.Set(ctx, "test-key", 42, time.Minute)
	if err != nil {
		t.Fatalf("failed to set value: %v", err)
	}

	count, err = store.Get(ctx, "test-key")
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if count != 42 {
		t.Errorf("expected count 42, got %d", count)
	}
}

func TestRedisStore_Increment(t *testing.T) {
	client := NewMockRedisClient()
	store := NewRedisStore(client, nil)
	ctx := context.Background()

	// First increment
	count, err := store.Increment(ctx, "counter", 1, time.Minute)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if count != 1 {
		t.Errorf("expected count 1, got %d", count)
	}

	// Second increment
	count, err = store.Increment(ctx, "counter", 1, time.Minute)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if count != 2 {
		t.Errorf("expected count 2, got %d", count)
	}

	// Increment by 5
	count, err = store.Increment(ctx, "counter", 5, time.Minute)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if count != 7 {
		t.Errorf("expected count 7, got %d", count)
	}
}

func TestRedisStore_Set(t *testing.T) {
	client := NewMockRedisClient()
	store := NewRedisStore(client, nil)
	ctx := context.Background()

	err := store.Set(ctx, "key1", 100, time.Minute)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}

	count, err := store.Get(ctx, "key1")
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if count != 100 {
		t.Errorf("expected count 100, got %d", count)
	}
}

func TestRedisStore_GetMulti(t *testing.T) {
	client := NewMockRedisClient()
	store := NewRedisStore(client, nil)
	ctx := context.Background()

	// Set some values
	store.Set(ctx, "k1", 10, time.Minute)
	store.Set(ctx, "k2", 20, time.Minute)
	store.Set(ctx, "k3", 30, time.Minute)

	// Get multiple
	result, err := store.GetMulti(ctx, []string{"k1", "k2", "k3", "k4"})
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}

	if result["k1"] != 10 {
		t.Errorf("expected k1=10, got %d", result["k1"])
	}
	if result["k2"] != 20 {
		t.Errorf("expected k2=20, got %d", result["k2"])
	}
	if result["k3"] != 30 {
		t.Errorf("expected k3=30, got %d", result["k3"])
	}
	if result["k4"] != 0 {
		t.Errorf("expected k4=0, got %d", result["k4"])
	}

	// Empty keys
	result, err = store.GetMulti(ctx, []string{})
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if len(result) != 0 {
		t.Errorf("expected empty result, got %v", result)
	}
}

func TestRedisStore_FailOpen(t *testing.T) {
	client := NewMockRedisClient()
	client.Close() // Simulate closed connection

	// With failOpen=true (default)
	store := NewRedisStore(client, nil)
	ctx := context.Background()

	// Operations should succeed even with closed connection
	count, err := store.Get(ctx, "test")
	if err != nil {
		t.Errorf("expected no error with failOpen, got %v", err)
	}
	if count != 0 {
		t.Errorf("expected count 0, got %d", count)
	}

	err = store.Set(ctx, "test", 1, time.Minute)
	if err != nil {
		t.Errorf("expected no error with failOpen, got %v", err)
	}
}

func TestRedisStore_FailClosed(t *testing.T) {
	client := NewMockRedisClient()
	client.Close() // Simulate closed connection

	// With failOpen=false
	config := DefaultRedisStoreConfig()
	config.FailOpen = false
	store := NewRedisStore(client, config)
	ctx := context.Background()

	// Operations should fail
	_, err := store.Get(ctx, "test")
	if err == nil {
		t.Error("expected error with failOpen=false")
	}

	err = store.Set(ctx, "test", 1, time.Minute)
	if err == nil {
		t.Error("expected error with failOpen=false")
	}
}

func TestRedisStore_Ping(t *testing.T) {
	client := NewMockRedisClient()
	store := NewRedisStore(client, nil)
	ctx := context.Background()

	err := store.Ping(ctx)
	if err != nil {
		t.Errorf("unexpected ping error: %v", err)
	}

	// After close
	client.Close()
	err = store.Ping(ctx)
	if err == nil {
		t.Error("expected error after close")
	}
}

func TestRedisStore_Close(t *testing.T) {
	client := NewMockRedisClient()
	store := NewRedisStore(client, nil)

	err := store.Close()
	if err != nil {
		t.Errorf("unexpected close error: %v", err)
	}
}

func TestRedisStore_Concurrent(t *testing.T) {
	client := NewMockRedisClient()
	store := NewRedisStore(client, nil)
	ctx := context.Background()

	var wg sync.WaitGroup
	concurrency := 100

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			store.Increment(ctx, "concurrent-counter", 1, time.Minute)
		}()
	}

	wg.Wait()

	count, err := store.Get(ctx, "concurrent-counter")
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if count != int64(concurrency) {
		t.Errorf("expected count %d, got %d", concurrency, count)
	}
}

func TestRedisStore_CustomPrefix(t *testing.T) {
	client := NewMockRedisClient()
	config := &RedisStoreConfig{
		Prefix:   "custom:",
		FailOpen: true,
	}
	store := NewRedisStore(client, config)
	ctx := context.Background()

	store.Set(ctx, "key", 123, time.Minute)

	// Verify the key uses custom prefix
	val, err := client.Get(ctx, "custom:key")
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if val != "123" {
		t.Errorf("expected value '123', got '%s'", val)
	}
}

func TestMockRedisClient_Expiration(t *testing.T) {
	client := NewMockRedisClient()
	ctx := context.Background()

	// Set with very short expiration
	client.Set(ctx, "expiring", "value", 10*time.Millisecond)

	// Should exist immediately
	val, err := client.Get(ctx, "expiring")
	if err != nil {
		t.Errorf("expected key to exist: %v", err)
	}
	if val != "value" {
		t.Errorf("expected 'value', got '%s'", val)
	}

	// Wait for expiration
	time.Sleep(20 * time.Millisecond)

	// Should be expired
	_, err = client.Get(ctx, "expiring")
	if err == nil {
		t.Error("expected key to be expired")
	}
}

func TestMockRedisClient_Incr(t *testing.T) {
	client := NewMockRedisClient()
	ctx := context.Background()

	// Incr non-existent key
	val, err := client.Incr(ctx, "counter")
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if val != 1 {
		t.Errorf("expected 1, got %d", val)
	}

	// Incr again
	val, err = client.Incr(ctx, "counter")
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if val != 2 {
		t.Errorf("expected 2, got %d", val)
	}
}

func TestMockRedisClient_Expire(t *testing.T) {
	client := NewMockRedisClient()
	ctx := context.Background()

	// Expire non-existent key
	ok, err := client.Expire(ctx, "nonexistent", time.Minute)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if ok {
		t.Error("expected false for non-existent key")
	}

	// Set and expire
	client.Set(ctx, "key", "value", 0)
	ok, err = client.Expire(ctx, "key", time.Minute)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if !ok {
		t.Error("expected true for existing key")
	}
}

func TestMockRedisClient_SetEvalFunc(t *testing.T) {
	client := NewMockRedisClient()
	ctx := context.Background()

	// Set custom eval function
	client.SetEvalFunc(func(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
		return []interface{}{int64(42), int64(1)}, nil
	})

	result, err := client.Eval(ctx, "custom script", []string{"key"}, 1, 2)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}

	results, ok := result.([]interface{})
	if !ok {
		t.Fatalf("expected []interface{}, got %T", result)
	}
	if len(results) != 2 {
		t.Errorf("expected 2 results, got %d", len(results))
	}
}

func TestMockRedisClient_Reset(t *testing.T) {
	client := NewMockRedisClient()
	ctx := context.Background()

	client.Set(ctx, "key", "value", 0)
	client.Close()

	// Reset should clear data and reopen
	client.Reset()

	err := client.Ping(ctx)
	if err != nil {
		t.Errorf("expected no error after reset: %v", err)
	}

	_, err = client.Get(ctx, "key")
	if err == nil {
		t.Error("expected key to be gone after reset")
	}
}

func TestDefaultRedisStoreConfig(t *testing.T) {
	config := DefaultRedisStoreConfig()

	if config.Prefix != "ratelimit:" {
		t.Errorf("expected prefix 'ratelimit:', got '%s'", config.Prefix)
	}
	if !config.FailOpen {
		t.Error("expected FailOpen to be true")
	}
	if config.PoolSize != 10 {
		t.Errorf("expected PoolSize 10, got %d", config.PoolSize)
	}
	if config.ConnectTimeout != 5*time.Second {
		t.Errorf("expected ConnectTimeout 5s, got %v", config.ConnectTimeout)
	}
	if config.MaxRetries != 3 {
		t.Errorf("expected MaxRetries 3, got %d", config.MaxRetries)
	}
}

func TestToInt64(t *testing.T) {
	tests := []struct {
		input    interface{}
		expected int64
		ok       bool
	}{
		{int64(42), 42, true},
		{int(42), 42, true},
		{"42", 42, true},
		{float64(42.5), 42, true},
		{nil, 0, false},
		{"invalid", 0, false},
		{struct{}{}, 0, false},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%T(%v)", tt.input, tt.input), func(t *testing.T) {
			val, ok := toInt64(tt.input)
			if ok != tt.ok {
				t.Errorf("expected ok=%v, got %v", tt.ok, ok)
			}
			if val != tt.expected {
				t.Errorf("expected %d, got %d", tt.expected, val)
			}
		})
	}
}

func TestRedisStore_SlidingWindowIncrement(t *testing.T) {
	client := NewMockRedisClient()

	// Set up custom eval function for sliding window
	client.SetEvalFunc(func(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
		// Simulate sliding window response: [count, allowed]
		return []interface{}{int64(5), int64(1)}, nil
	})

	store := NewRedisStore(client, nil)
	ctx := context.Background()

	count, allowed, err := store.SlidingWindowIncrement(ctx, "sw-key", time.Minute, 10)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if count != 5 {
		t.Errorf("expected count 5, got %d", count)
	}
	if !allowed {
		t.Error("expected allowed=true")
	}
}

func TestRedisStore_SlidingWindowIncrement_Denied(t *testing.T) {
	client := NewMockRedisClient()

	// Set up eval to simulate rate limit exceeded
	client.SetEvalFunc(func(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
		return []interface{}{int64(10), int64(0)}, nil // at limit, denied
	})

	store := NewRedisStore(client, nil)
	ctx := context.Background()

	count, allowed, err := store.SlidingWindowIncrement(ctx, "sw-key", time.Minute, 10)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if count != 10 {
		t.Errorf("expected count 10, got %d", count)
	}
	if allowed {
		t.Error("expected allowed=false")
	}
}

func TestRedisStore_TokenBucketCheck(t *testing.T) {
	client := NewMockRedisClient()

	// Set up custom eval function for token bucket
	client.SetEvalFunc(func(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
		return []interface{}{int64(8), int64(1)}, nil // 8 tokens remaining, allowed
	})

	store := NewRedisStore(client, nil)
	ctx := context.Background()

	remaining, allowed, err := store.TokenBucketCheck(ctx, "tb-key", 10.0, 10)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if remaining != 8 {
		t.Errorf("expected remaining 8, got %d", remaining)
	}
	if !allowed {
		t.Error("expected allowed=true")
	}
}

func TestRedisStore_TokenBucketCheck_Denied(t *testing.T) {
	client := NewMockRedisClient()

	// Set up eval to simulate no tokens
	client.SetEvalFunc(func(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
		return []interface{}{int64(0), int64(0)}, nil // 0 tokens, denied
	})

	store := NewRedisStore(client, nil)
	ctx := context.Background()

	remaining, allowed, err := store.TokenBucketCheck(ctx, "tb-key", 10.0, 10)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if remaining != 0 {
		t.Errorf("expected remaining 0, got %d", remaining)
	}
	if allowed {
		t.Error("expected allowed=false")
	}
}

func TestRedisStore_EvalError_FailOpen(t *testing.T) {
	client := NewMockRedisClient()

	// Set up eval to return error
	client.SetEvalFunc(func(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
		return nil, fmt.Errorf("redis error")
	})

	store := NewRedisStore(client, nil) // failOpen=true by default
	ctx := context.Background()

	// Should allow with failOpen
	_, allowed, err := store.SlidingWindowIncrement(ctx, "key", time.Minute, 10)
	if err != nil {
		t.Errorf("expected no error with failOpen: %v", err)
	}
	if !allowed {
		t.Error("expected allowed=true with failOpen")
	}

	remaining, allowed, err := store.TokenBucketCheck(ctx, "key", 10.0, 10)
	if err != nil {
		t.Errorf("expected no error with failOpen: %v", err)
	}
	if remaining != 10 {
		t.Errorf("expected remaining=burst with failOpen, got %d", remaining)
	}
	if !allowed {
		t.Error("expected allowed=true with failOpen")
	}
}

func TestRedisStore_BadResultFormat(t *testing.T) {
	client := NewMockRedisClient()

	// Set up eval to return bad format
	client.SetEvalFunc(func(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
		return "bad result", nil
	})

	store := NewRedisStore(client, nil) // failOpen=true
	ctx := context.Background()

	// Should handle gracefully with failOpen
	_, allowed, err := store.SlidingWindowIncrement(ctx, "key", time.Minute, 10)
	if err != nil {
		t.Errorf("expected no error with failOpen: %v", err)
	}
	if !allowed {
		t.Error("expected allowed=true with failOpen")
	}
}
