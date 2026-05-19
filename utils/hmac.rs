use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;

/// Generate SHA256 hash of payload and return as uppercase hex
pub fn generate_payload_hash(payload: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(payload.as_bytes());
    let result = hasher.finalize();
    hex::encode(result).to_uppercase()
}

/// Generate HMAC-SHA256 signature for request
/// hmac_string format: method|uri|contentType|accept|traceId|timestamp|payloadHash
/// Note: timestamp here is epoch milliseconds
pub fn generate_request_hmac(
    method: &str,
    uri: &str,
    content_type: &str,
    accept: &str,
    trace_id: &str,
    timestamp_millis: &str,
    payload_hash: &str,
    secret_key: &str,
) -> String {
    let hmac_string = format!(
        "{}|{}|{}|{}|{}|{}|{}",
        method, uri, content_type, accept, trace_id, timestamp_millis, payload_hash
    );

    let mut mac = HmacSha256::new_from_slice(secret_key.as_bytes()).expect("HMAC key error");

    mac.update(hmac_string.as_bytes());
    let result = mac.finalize().into_bytes();

    hex::encode(result)
}

/// Generate HMAC-SHA256 signature for response validation
/// hmac_string format: status|contentType|traceId|timestamp|responseBodyHash
#[allow(dead_code)]
pub fn generate_response_hmac(
    status: u16,
    content_type: &str,
    trace_id: &str,
    timestamp: &str,
    response_body_hash: &str,
    secret_key: &str,
) -> String {
    let hmac_string = format!(
        "{}|{}|{}|{}|{}",
        status, content_type, trace_id, timestamp, response_body_hash
    );

    let mut mac = HmacSha256::new_from_slice(secret_key.as_bytes()).expect("HMAC key error");

    mac.update(hmac_string.as_bytes());
    let result = mac.finalize().into_bytes();

    hex::encode(result)
}
