package ratelimit

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

// RedisStore implements RateLimitStore using Redis.
// It supports both single-node Redis and Redis Cluster.
type RedisStore struct {
	client   RedisClient
	prefix   string
	pool     sync.Pool
	failOpen bool
}

// RedisClient defines the interface for Redis operations.
// This allows for different Redis client implementations.
type RedisClient interface {
	// Get gets a value
	Get(ctx context.Context, key string) (string, error)
	// Set sets a value with expiration
	Set(ctx context.Context, key string, value interface{}, expiration time.Duration) error
	// Incr increments a value
	Incr(ctx context.Context, key string) (int64, error)
	// IncrBy increments by a specific amount
	IncrBy(ctx context.Context, key string, value int64) (int64, error)
	// Expire sets expiration
	Expire(ctx context.Context, key string, expiration time.Duration) (bool, error)
	// MGet gets multiple values
	MGet(ctx context.Context, keys ...string) ([]interface{}, error)
	// Eval executes a Lua script
	Eval(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error)
	// Ping checks connectivity
	Ping(ctx context.Context) error
	// Close closes the client
	Close() error
}

// RedisStoreConfig configures the Redis store.
type RedisStoreConfig struct {
	// Prefix for all keys (default: "ratelimit:")
	Prefix string

	// FailOpen determines behavior on Redis errors.
	// If true, requests are allowed when Redis is unavailable.
	FailOpen bool

	// PoolSize is the connection pool size (default: 10)
	PoolSize int

	// ConnectTimeout is the connection timeout (default: 5s)
	ConnectTimeout time.Duration

	// ReadTimeout is the read timeout (default: 3s)
	ReadTimeout time.Duration

	// WriteTimeout is the write timeout (default: 3s)
	WriteTimeout time.Duration

	// MaxRetries is the max number of retries (default: 3)
	MaxRetries int

	// RetryBackoff is the backoff between retries (default: 10ms)
	RetryBackoff time.Duration
}

// DefaultRedisStoreConfig returns default configuration.
func DefaultRedisStoreConfig() *RedisStoreConfig {
	return &RedisStoreConfig{
		Prefix:         "ratelimit:",
		FailOpen:       true,
		PoolSize:       10,
		ConnectTimeout: 5 * time.Second,
		ReadTimeout:    3 * time.Second,
		WriteTimeout:   3 * time.Second,
		MaxRetries:     3,
		RetryBackoff:   10 * time.Millisecond,
	}
}

// NewRedisStore creates a new Redis-backed rate limit store.
func NewRedisStore(client RedisClient, config *RedisStoreConfig) *RedisStore {
	if config == nil {
		config = DefaultRedisStoreConfig()
	}

	return &RedisStore{
		client:   client,
		prefix:   config.Prefix,
		failOpen: config.FailOpen,
	}
}

// Get retrieves the current count for a key.
func (s *RedisStore) Get(ctx context.Context, key string) (int64, error) {
	fullKey := s.prefix + key

	val, err := s.client.Get(ctx, fullKey)
	if err != nil {
		// Key doesn't exist
		if strings.Contains(err.Error(), "nil") || strings.Contains(err.Error(), "not found") {
			return 0, nil
		}
		if s.failOpen {
			return 0, nil
		}
		return 0, fmt.Errorf("redis get: %w", err)
	}

	count, err := strconv.ParseInt(val, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse int: %w", err)
	}

	return count, nil
}

// Increment atomically increments and returns the new value.
func (s *RedisStore) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	fullKey := s.prefix + key

	// Use Lua script for atomic increment with TTL
	script := `
		local current = redis.call('INCRBY', KEYS[1], ARGV[1])
		if tonumber(current) == tonumber(ARGV[1]) then
			redis.call('PEXPIRE', KEYS[1], ARGV[2])
		end
		return current
	`

	result, err := s.client.Eval(ctx, script, []string{fullKey}, delta, ttl.Milliseconds())
	if err != nil {
		// Fallback to simple incr + expire
		count, incrErr := s.client.IncrBy(ctx, fullKey, delta)
		if incrErr != nil {
			if s.failOpen {
				return delta, nil
			}
			return 0, fmt.Errorf("redis incr: %w", incrErr)
		}

		// Set expire only on first increment
		if count == delta {
			s.client.Expire(ctx, fullKey, ttl)
		}

		return count, nil
	}

	switch v := result.(type) {
	case int64:
		return v, nil
	case string:
		return strconv.ParseInt(v, 10, 64)
	default:
		if s.failOpen {
			return delta, nil
		}
		return 0, fmt.Errorf("unexpected result type: %T", result)
	}
}

// Set sets a value with TTL.
func (s *RedisStore) Set(ctx context.Context, key string, value int64, ttl time.Duration) error {
	fullKey := s.prefix + key

	err := s.client.Set(ctx, fullKey, value, ttl)
	if err != nil {
		if s.failOpen {
			return nil
		}
		return fmt.Errorf("redis set: %w", err)
	}

	return nil
}

// GetMulti retrieves multiple keys.
func (s *RedisStore) GetMulti(ctx context.Context, keys []string) (map[string]int64, error) {
	if len(keys) == 0 {
		return map[string]int64{}, nil
	}

	fullKeys := make([]string, len(keys))
	for i, k := range keys {
		fullKeys[i] = s.prefix + k
	}

	values, err := s.client.MGet(ctx, fullKeys...)
	if err != nil {
		if s.failOpen {
			result := make(map[string]int64)
			for _, k := range keys {
				result[k] = 0
			}
			return result, nil
		}
		return nil, fmt.Errorf("redis mget: %w", err)
	}

	result := make(map[string]int64, len(keys))
	for i, k := range keys {
		if i < len(values) && values[i] != nil {
			switch v := values[i].(type) {
			case string:
				count, _ := strconv.ParseInt(v, 10, 64)
				result[k] = count
			case int64:
				result[k] = v
			}
		} else {
			result[k] = 0
		}
	}

	return result, nil
}

// SlidingWindowIncrement performs a sliding window rate limit check using Redis.
// This uses a more efficient algorithm with sorted sets.
func (s *RedisStore) SlidingWindowIncrement(ctx context.Context, key string, windowSize time.Duration, limit int64) (int64, bool, error) {
	fullKey := s.prefix + "sw:" + key
	now := time.Now().UnixMilli()
	windowStart := now - windowSize.Milliseconds()

	// Lua script for atomic sliding window
	script := `
		local key = KEYS[1]
		local now = tonumber(ARGV[1])
		local window_start = tonumber(ARGV[2])
		local limit = tonumber(ARGV[3])
		local window_ms = tonumber(ARGV[4])

		-- Remove old entries
		redis.call('ZREMRANGEBYSCORE', key, '-inf', window_start)

		-- Count current entries
		local count = redis.call('ZCARD', key)

		if count < limit then
			-- Add new entry
			redis.call('ZADD', key, now, now .. '-' .. math.random())
			redis.call('PEXPIRE', key, window_ms)
			return {count + 1, 1}
		end

		return {count, 0}
	`

	result, err := s.client.Eval(ctx, script, []string{fullKey},
		now, windowStart, limit, windowSize.Milliseconds())
	if err != nil {
		if s.failOpen {
			return 0, true, nil
		}
		return 0, false, fmt.Errorf("redis eval: %w", err)
	}

	results, ok := result.([]interface{})
	if !ok || len(results) != 2 {
		if s.failOpen {
			return 0, true, nil
		}
		return 0, false, fmt.Errorf("unexpected result format")
	}

	count, _ := toInt64(results[0])
	allowed := toInt64Value(results[1]) == 1

	return count, allowed, nil
}

// TokenBucketCheck performs a token bucket rate limit check.
func (s *RedisStore) TokenBucketCheck(ctx context.Context, key string, rate float64, burst int64) (int64, bool, error) {
	fullKey := s.prefix + "tb:" + key
	now := time.Now().UnixMilli()

	// Lua script for atomic token bucket
	script := `
		local key = KEYS[1]
		local rate = tonumber(ARGV[1])
		local burst = tonumber(ARGV[2])
		local now = tonumber(ARGV[3])

		local data = redis.call('HMGET', key, 'tokens', 'last_update')
		local tokens = tonumber(data[1]) or burst
		local last_update = tonumber(data[2]) or now

		-- Add tokens based on elapsed time
		local elapsed = (now - last_update) / 1000
		tokens = math.min(burst, tokens + elapsed * rate)

		if tokens >= 1 then
			tokens = tokens - 1
			redis.call('HMSET', key, 'tokens', tokens, 'last_update', now)
			redis.call('PEXPIRE', key, math.ceil(burst / rate * 1000) + 1000)
			return {math.floor(tokens), 1}
		end

		redis.call('HMSET', key, 'tokens', tokens, 'last_update', now)
		redis.call('PEXPIRE', key, math.ceil(burst / rate * 1000) + 1000)
		return {0, 0}
	`

	result, err := s.client.Eval(ctx, script, []string{fullKey}, rate, burst, now)
	if err != nil {
		if s.failOpen {
			return burst, true, nil
		}
		return 0, false, fmt.Errorf("redis eval: %w", err)
	}

	results, ok := result.([]interface{})
	if !ok || len(results) != 2 {
		if s.failOpen {
			return burst, true, nil
		}
		return 0, false, fmt.Errorf("unexpected result format")
	}

	remaining, _ := toInt64(results[0])
	allowed := toInt64Value(results[1]) == 1

	return remaining, allowed, nil
}

// Ping checks Redis connectivity.
func (s *RedisStore) Ping(ctx context.Context) error {
	return s.client.Ping(ctx)
}

// Close closes the Redis connection.
func (s *RedisStore) Close() error {
	return s.client.Close()
}

// Helper functions for type conversion
func toInt64(v interface{}) (int64, bool) {
	switch val := v.(type) {
	case int64:
		return val, true
	case int:
		return int64(val), true
	case string:
		i, err := strconv.ParseInt(val, 10, 64)
		return i, err == nil
	case float64:
		return int64(val), true
	default:
		return 0, false
	}
}

func toInt64Value(v interface{}) int64 {
	val, _ := toInt64(v)
	return val
}

// MockRedisClient is a mock implementation for testing.
type MockRedisClient struct {
	data   sync.Map
	evalFn func(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error)
	closed bool
	mu     sync.Mutex
}

// NewMockRedisClient creates a mock Redis client.
func NewMockRedisClient() *MockRedisClient {
	return &MockRedisClient{}
}

type mockEntry struct {
	value   string
	expires time.Time
}

func (m *MockRedisClient) Get(ctx context.Context, key string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return "", fmt.Errorf("connection closed")
	}

	if v, ok := m.data.Load(key); ok {
		entry := v.(*mockEntry)
		if entry.expires.IsZero() || time.Now().Before(entry.expires) {
			return entry.value, nil
		}
		m.data.Delete(key)
	}
	return "", fmt.Errorf("key not found")
}

func (m *MockRedisClient) Set(ctx context.Context, key string, value interface{}, expiration time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return fmt.Errorf("connection closed")
	}

	var expires time.Time
	if expiration > 0 {
		expires = time.Now().Add(expiration)
	}

	m.data.Store(key, &mockEntry{
		value:   fmt.Sprintf("%v", value),
		expires: expires,
	})
	return nil
}

func (m *MockRedisClient) Incr(ctx context.Context, key string) (int64, error) {
	return m.IncrBy(ctx, key, 1)
}

func (m *MockRedisClient) IncrBy(ctx context.Context, key string, delta int64) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return 0, fmt.Errorf("connection closed")
	}

	var current int64
	if v, ok := m.data.Load(key); ok {
		entry := v.(*mockEntry)
		current, _ = strconv.ParseInt(entry.value, 10, 64) //nolint:errcheck // mock: default 0 on parse failure is acceptable
	}

	newVal := current + delta
	m.data.Store(key, &mockEntry{value: strconv.FormatInt(newVal, 10)})
	return newVal, nil
}

func (m *MockRedisClient) Expire(ctx context.Context, key string, expiration time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return false, fmt.Errorf("connection closed")
	}

	if v, ok := m.data.Load(key); ok {
		entry := v.(*mockEntry)
		entry.expires = time.Now().Add(expiration)
		m.data.Store(key, entry)
		return true, nil
	}
	return false, nil
}

func (m *MockRedisClient) MGet(ctx context.Context, keys ...string) ([]interface{}, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return nil, fmt.Errorf("connection closed")
	}

	result := make([]interface{}, len(keys))
	for i, key := range keys {
		if v, ok := m.data.Load(key); ok {
			entry := v.(*mockEntry)
			if entry.expires.IsZero() || time.Now().Before(entry.expires) {
				result[i] = entry.value
			}
		}
	}
	return result, nil
}

func (m *MockRedisClient) Eval(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return nil, fmt.Errorf("connection closed")
	}

	if m.evalFn != nil {
		return m.evalFn(ctx, script, keys, args...)
	}

	// Default behavior: simulate increment with TTL
	if len(keys) > 0 && len(args) >= 2 {
		key := keys[0]
		delta, _ := toInt64(args[0])

		var current int64
		if v, ok := m.data.Load(key); ok {
			entry := v.(*mockEntry)
			current, _ = strconv.ParseInt(entry.value, 10, 64) //nolint:errcheck // mock: default 0 on parse failure is acceptable
		}

		newVal := current + delta
		ttlMs, _ := toInt64(args[1])
		expires := time.Now().Add(time.Duration(ttlMs) * time.Millisecond)

		m.data.Store(key, &mockEntry{
			value:   strconv.FormatInt(newVal, 10),
			expires: expires,
		})

		return newVal, nil
	}

	return nil, fmt.Errorf("unsupported script")
}

func (m *MockRedisClient) Ping(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return fmt.Errorf("connection closed")
	}
	return nil
}

func (m *MockRedisClient) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.closed = true
	return nil
}

// SetEvalFunc sets a custom eval function for testing.
func (m *MockRedisClient) SetEvalFunc(fn func(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error)) {
	m.evalFn = fn
}

// Reset resets the mock client state.
func (m *MockRedisClient) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.data = sync.Map{}
	m.closed = false
}
