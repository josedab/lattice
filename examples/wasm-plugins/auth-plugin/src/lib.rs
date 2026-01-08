//! JWT Authentication Plugin for Lattice
//!
//! This plugin validates JWT tokens in the Authorization header
//! and rejects requests without valid authentication.

use lattice_wasm_sdk::*;

/// Called on every incoming request.
#[no_mangle]
pub extern "C" fn on_request() -> i32 {
    let path = get_request_path();

    // Skip auth for health check endpoints
    if path == "/health" || path == "/healthz" || path == "/ready" {
        return FILTER_CONTINUE;
    }

    // Get the Authorization header
    let auth_header = match get_request_header("Authorization") {
        Some(h) => h,
        None => {
            log_warn("Request missing Authorization header");
            set_response_status(401);
            set_response_header("WWW-Authenticate", "Bearer realm=\"lattice\"");
            set_response_header("Content-Type", "application/json");
            return FILTER_STOP;
        }
    };

    // Check for Bearer token
    if !auth_header.starts_with("Bearer ") {
        log_warn("Invalid Authorization header format");
        set_response_status(401);
        set_response_header("WWW-Authenticate", "Bearer realm=\"lattice\"");
        return FILTER_STOP;
    }

    let token = &auth_header[7..]; // Skip "Bearer "

    // Basic JWT structure validation (header.payload.signature)
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() != 3 {
        log_warn("Invalid JWT structure");
        set_response_status(401);
        set_response_header("X-Auth-Error", "invalid_token");
        return FILTER_STOP;
    }

    // In a real implementation, you would:
    // 1. Decode and verify the JWT signature
    // 2. Check expiration (exp claim)
    // 3. Validate issuer (iss claim)
    // 4. Check audience (aud claim)

    // For this example, we just check that token parts are non-empty
    if parts.iter().any(|p| p.is_empty()) {
        log_warn("JWT contains empty parts");
        set_response_status(401);
        set_response_header("X-Auth-Error", "malformed_token");
        return FILTER_STOP;
    }

    // Add headers for upstream services
    set_request_header("X-Auth-Verified", "true");
    set_request_header("X-Auth-Method", "jwt");

    log_info(&format!("Authenticated request to {}", path));

    FILTER_CONTINUE
}

/// Called on every response.
#[no_mangle]
pub extern "C" fn on_response() -> i32 {
    // Add security headers
    set_response_header("X-Content-Type-Options", "nosniff");
    set_response_header("X-Frame-Options", "DENY");

    FILTER_CONTINUE
}
