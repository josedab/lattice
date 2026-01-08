//! Rate Limiting Plugin for Lattice
//!
//! This plugin implements a sliding window rate limiter using
//! shared state across requests.

use lattice_wasm_sdk::*;

// Configuration: requests per minute (from plugin config or default)
const DEFAULT_RATE_LIMIT: u64 = 100;
const WINDOW_SIZE_MS: u64 = 60_000; // 1 minute

/// Called on every incoming request.
#[no_mangle]
pub extern "C" fn on_request() -> i32 {
    // Get client identifier (use X-Forwarded-For or fallback)
    let client_id = get_request_header("X-Forwarded-For")
        .or_else(|| get_request_header("X-Real-IP"))
        .unwrap_or_else(|| "unknown".to_string());

    // Get rate limit from config or use default
    let rate_limit: u64 = get_config("rate_limit")
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_RATE_LIMIT);

    let now = current_time_millis();
    let window_start = now - WINDOW_SIZE_MS;

    // Build the key for this client's rate limit data
    let key = format!("ratelimit:{}", client_id);

    // Get existing request timestamps
    let mut timestamps: Vec<u64> = get_shared(&key)
        .map(|data| parse_timestamps(&data))
        .unwrap_or_default();

    // Remove timestamps outside the window
    timestamps.retain(|&ts| ts > window_start);

    // Check if rate limit exceeded
    if timestamps.len() as u64 >= rate_limit {
        log_warn(&format!(
            "Rate limit exceeded for client {}: {} requests in window",
            client_id,
            timestamps.len()
        ));

        set_response_status(429); // Too Many Requests
        set_response_header("Retry-After", "60");
        set_response_header("X-RateLimit-Limit", &rate_limit.to_string());
        set_response_header("X-RateLimit-Remaining", "0");
        set_response_header(
            "X-RateLimit-Reset",
            &((window_start + WINDOW_SIZE_MS) / 1000).to_string(),
        );

        return FILTER_STOP;
    }

    // Add current timestamp
    timestamps.push(now);

    // Save updated timestamps
    let data = serialize_timestamps(&timestamps);
    set_shared(&key, &data);

    // Add rate limit headers
    let remaining = rate_limit - timestamps.len() as u64;
    set_response_header("X-RateLimit-Limit", &rate_limit.to_string());
    set_response_header("X-RateLimit-Remaining", &remaining.to_string());
    set_response_header(
        "X-RateLimit-Reset",
        &((window_start + WINDOW_SIZE_MS) / 1000).to_string(),
    );

    log_debug(&format!(
        "Rate limit check passed for {}: {}/{} requests",
        client_id,
        timestamps.len(),
        rate_limit
    ));

    FILTER_CONTINUE
}

/// Called on every response.
#[no_mangle]
pub extern "C" fn on_response() -> i32 {
    FILTER_CONTINUE
}

/// Parse timestamps from serialized bytes.
fn parse_timestamps(data: &[u8]) -> Vec<u64> {
    // Simple format: 8-byte little-endian u64s
    data.chunks(8)
        .filter_map(|chunk| {
            if chunk.len() == 8 {
                Some(u64::from_le_bytes(chunk.try_into().unwrap()))
            } else {
                None
            }
        })
        .collect()
}

/// Serialize timestamps to bytes.
fn serialize_timestamps(timestamps: &[u64]) -> Vec<u8> {
    let mut data = Vec::with_capacity(timestamps.len() * 8);
    for ts in timestamps {
        data.extend_from_slice(&ts.to_le_bytes());
    }
    data
}
