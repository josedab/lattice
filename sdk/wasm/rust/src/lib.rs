//! Lattice Wasm Plugin SDK for Rust
//!
//! This SDK provides the building blocks for creating WebAssembly plugins
//! that extend Lattice proxy functionality.
//!
//! # Example
//!
//! ```rust,no_run
//! use lattice_wasm_sdk::*;
//!
//! #[no_mangle]
//! pub extern "C" fn on_request() -> i32 {
//!     // Log the request
//!     log_info(&format!("Request: {} {}", get_request_method(), get_request_path()));
//!
//!     // Add a custom header
//!     set_request_header("X-Plugin-Processed", "true");
//!
//!     // Check for auth header
//!     if get_request_header("Authorization").is_none() {
//!         set_response_status(401);
//!         set_response_header("WWW-Authenticate", "Bearer");
//!         return FILTER_STOP;
//!     }
//!
//!     FILTER_CONTINUE
//! }
//!
//! #[no_mangle]
//! pub extern "C" fn on_response() -> i32 {
//!     // Add response headers
//!     set_response_header("X-Processed-By", "lattice-wasm");
//!     FILTER_CONTINUE
//! }
//! ```

/// Continue processing the request/response.
pub const FILTER_CONTINUE: i32 = 0;

/// Stop processing and return immediately.
pub const FILTER_STOP: i32 = 1;

/// Log levels
pub const LOG_TRACE: u32 = 0;
pub const LOG_DEBUG: u32 = 1;
pub const LOG_INFO: u32 = 2;
pub const LOG_WARN: u32 = 3;
pub const LOG_ERROR: u32 = 4;

// Host function declarations
extern "C" {
    fn log(level: u32, msg_ptr: *const u8, msg_len: u32);
    fn get_request_header(
        key_ptr: *const u8,
        key_len: u32,
        val_buf_ptr: *mut u8,
        val_buf_len: u32,
    ) -> u32;
    fn set_request_header(
        key_ptr: *const u8,
        key_len: u32,
        val_ptr: *const u8,
        val_len: u32,
    ) -> u32;
    fn get_request_path(buf_ptr: *mut u8, buf_len: u32) -> u32;
    fn get_request_method(buf_ptr: *mut u8, buf_len: u32) -> u32;
    fn set_response_status(status: u32);
    fn set_response_header(
        key_ptr: *const u8,
        key_len: u32,
        val_ptr: *const u8,
        val_len: u32,
    ) -> u32;
    fn get_response_header(
        key_ptr: *const u8,
        key_len: u32,
        val_buf_ptr: *mut u8,
        val_buf_len: u32,
    ) -> u32;
    fn get_request_body(buf_ptr: *mut u8, buf_len: u32) -> u32;
    fn get_config(
        key_ptr: *const u8,
        key_len: u32,
        val_buf_ptr: *mut u8,
        val_buf_len: u32,
    ) -> u32;
    fn get_shared_data(
        key_ptr: *const u8,
        key_len: u32,
        val_buf_ptr: *mut u8,
        val_buf_len: u32,
    ) -> u32;
    fn set_shared_data(
        key_ptr: *const u8,
        key_len: u32,
        val_ptr: *const u8,
        val_len: u32,
    ) -> u32;
    fn get_current_time_millis() -> u64;
}

const BUFFER_SIZE: usize = 4096;

/// Log a message at the specified level.
pub fn log_msg(level: u32, msg: &str) {
    unsafe {
        log(level, msg.as_ptr(), msg.len() as u32);
    }
}

/// Log a trace message.
pub fn log_trace(msg: &str) {
    log_msg(LOG_TRACE, msg);
}

/// Log a debug message.
pub fn log_debug(msg: &str) {
    log_msg(LOG_DEBUG, msg);
}

/// Log an info message.
pub fn log_info(msg: &str) {
    log_msg(LOG_INFO, msg);
}

/// Log a warning message.
pub fn log_warn(msg: &str) {
    log_msg(LOG_WARN, msg);
}

/// Log an error message.
pub fn log_error(msg: &str) {
    log_msg(LOG_ERROR, msg);
}

/// Get the value of a request header.
pub fn get_request_header_value(key: &str) -> Option<String> {
    let mut buf = [0u8; BUFFER_SIZE];
    let len = unsafe {
        get_request_header(
            key.as_ptr(),
            key.len() as u32,
            buf.as_mut_ptr(),
            BUFFER_SIZE as u32,
        )
    };
    if len == 0 {
        return None;
    }
    Some(String::from_utf8_lossy(&buf[..len as usize]).to_string())
}

/// Set a request header value.
pub fn set_request_header_value(key: &str, value: &str) -> bool {
    unsafe {
        set_request_header(
            key.as_ptr(),
            key.len() as u32,
            value.as_ptr(),
            value.len() as u32,
        ) == 1
    }
}

/// Get the request path.
pub fn get_request_path_value() -> String {
    let mut buf = [0u8; BUFFER_SIZE];
    let len = unsafe { get_request_path(buf.as_mut_ptr(), BUFFER_SIZE as u32) };
    String::from_utf8_lossy(&buf[..len as usize]).to_string()
}

/// Get the request method.
pub fn get_request_method_value() -> String {
    let mut buf = [0u8; BUFFER_SIZE];
    let len = unsafe { get_request_method(buf.as_mut_ptr(), BUFFER_SIZE as u32) };
    String::from_utf8_lossy(&buf[..len as usize]).to_string()
}

/// Set the response status code.
pub fn set_response_status_code(status: u32) {
    unsafe {
        set_response_status(status);
    }
}

/// Set a response header value.
pub fn set_response_header_value(key: &str, value: &str) -> bool {
    unsafe {
        set_response_header(
            key.as_ptr(),
            key.len() as u32,
            value.as_ptr(),
            value.len() as u32,
        ) == 1
    }
}

/// Get the value of a response header.
pub fn get_response_header_value(key: &str) -> Option<String> {
    let mut buf = [0u8; BUFFER_SIZE];
    let len = unsafe {
        get_response_header(
            key.as_ptr(),
            key.len() as u32,
            buf.as_mut_ptr(),
            BUFFER_SIZE as u32,
        )
    };
    if len == 0 {
        return None;
    }
    Some(String::from_utf8_lossy(&buf[..len as usize]).to_string())
}

/// Get the request body (up to buffer size).
pub fn get_request_body_bytes() -> Vec<u8> {
    let mut buf = [0u8; BUFFER_SIZE];
    let len = unsafe { get_request_body(buf.as_mut_ptr(), BUFFER_SIZE as u32) };
    buf[..len as usize].to_vec()
}

/// Get a configuration value.
pub fn get_config_value(key: &str) -> Option<String> {
    let mut buf = [0u8; BUFFER_SIZE];
    let len = unsafe {
        get_config(
            key.as_ptr(),
            key.len() as u32,
            buf.as_mut_ptr(),
            BUFFER_SIZE as u32,
        )
    };
    if len == 0 {
        return None;
    }
    Some(String::from_utf8_lossy(&buf[..len as usize]).to_string())
}

/// Get shared data (cross-request state).
pub fn get_shared_data_value(key: &str) -> Option<Vec<u8>> {
    let mut buf = [0u8; BUFFER_SIZE];
    let len = unsafe {
        get_shared_data(
            key.as_ptr(),
            key.len() as u32,
            buf.as_mut_ptr(),
            BUFFER_SIZE as u32,
        )
    };
    if len == 0 {
        return None;
    }
    Some(buf[..len as usize].to_vec())
}

/// Set shared data (cross-request state).
pub fn set_shared_data_value(key: &str, value: &[u8]) -> bool {
    unsafe {
        set_shared_data(
            key.as_ptr(),
            key.len() as u32,
            value.as_ptr(),
            value.len() as u32,
        ) == 1
    }
}

/// Get current time in milliseconds since epoch.
pub fn current_time_millis() -> u64 {
    unsafe { get_current_time_millis() }
}

// Re-export for convenience (using shorter names matching the typical usage)
pub use get_request_header_value as get_request_header;
pub use set_request_header_value as set_request_header;
pub use get_request_path_value as get_request_path;
pub use get_request_method_value as get_request_method;
pub use set_response_status_code as set_response_status;
pub use set_response_header_value as set_response_header;
pub use get_response_header_value as get_response_header;
pub use get_request_body_bytes as get_request_body;
pub use get_config_value as get_config;
pub use get_shared_data_value as get_shared;
pub use set_shared_data_value as set_shared;
