// ─────────────────────────────────────────────────────────────────────────────
// REFERENCE ONLY — Rust implementation of GCP Secret Manager fetcher and
// MongoDB replica-set + mTLS client builder from om-client-secrets.
//
// This file is kept here so we can port it to Go (see db/gcp_secret.go and
// db/mongo.go). Do NOT compile this file — it is for documentation only.
// ─────────────────────────────────────────────────────────────────────────────

async fn fetch_gcp_secret(
    name: &str,
    auth_manager: &std::sync::Arc<dyn gcp_auth::TokenProvider>,
    http_client: &reqwest::Client,
) -> Value {
    info!("[GCP-SM] Fetching secret: '{}'", name);

    let token = auth_manager
        .token(&["https://www.googleapis.com/auth/cloud-platform"])
        .await
        .unwrap_or_else(|e| panic!("[GCP-SM] Failed to fetch token: {:?}", e));

    let url = format!("https://secretmanager.googleapis.com/v1/{}:access", name);

    let http_resp = http_client
        .get(&url)
        .bearer_auth(token.as_str())
        .send()
        .await
        .unwrap_or_else(|e| panic!("[GCP-SM] HTTP request failed for '{}': {:?}", name, e));

    let body_text = http_resp.text().await.unwrap_or_else(|e| {
        panic!(
            "[GCP-SM] Failed to read response body for '{}': {:?}",
            name, e
        )
    });

    let resp: Value = serde_json::from_str(&body_text).unwrap_or_else(|e| {
        panic!(
            "[GCP-SM] Invalid JSON response for '{}': {:?}\nBody: {}",
            name, e, body_text
        )
    });

    if let Some(err) = resp.get("error") {
        panic!("[GCP-SM] API error for '{}':\n{:#}", name, err);
    }

    let base64_data = resp["payload"]["data"].as_str().unwrap_or_else(|| {
        panic!(
            "[GCP-SM] Missing payload.data for '{}'.\nFull response:\n{:#}",
            name, resp
        )
    });

    let decoded = base64::engine::general_purpose::STANDARD
        .decode(base64_data.trim())
        .unwrap_or_else(|e| panic!("[GCP-SM] base64 decode failed for '{}': {}", name, e));

    serde_json::from_slice(&decoded).unwrap_or_else(|e| {
        panic!(
            "[GCP-SM] JSON parse of decoded secret '{}' failed: {}",
            name, e
        )
    })
}

/// Builds a MongoDB Client from a structured GCP secret containing
/// host1/host2/host3/replSet/pem/ca fields (replica set with mTLS).
async fn build_mongo_client_from_secret(secret: &Value, label: &str, cert_prefix: &str) -> Client {
    let host1 = secret["host1"]
        .as_str()
        .unwrap_or_else(|| panic!("[{}] 'host1' missing", label));
    let host2 = secret["host2"]
        .as_str()
        .unwrap_or_else(|| panic!("[{}] 'host2' missing", label));
    let host3 = secret["host3"]
        .as_str()
        .unwrap_or_else(|| panic!("[{}] 'host3' missing", label));
    let repl_set = secret["replSet"]
        .as_str()
        .unwrap_or_else(|| panic!("[{}] 'replSet' missing", label));
    let pem_data = secret["pem"]
        .as_str()
        .unwrap_or_else(|| panic!("[{}] 'pem' missing", label));
    let ca_data = secret["ca"]
        .as_str()
        .unwrap_or_else(|| panic!("[{}] 'ca' missing", label));

    // Write TLS cert files to disk
    let cert_dir = format!("/app/certs/{}", cert_prefix);
    let pem_path = format!("{}/client.pem", cert_dir);
    let ca_path = format!("{}/ca.pem", cert_dir);

    fs::create_dir_all(&cert_dir)
        .unwrap_or_else(|e| panic!("[{}] Failed to create cert dir: {:?}", label, e));
    fs::write(&pem_path, pem_data)
        .unwrap_or_else(|e| panic!("[{}] Failed to write PEM: {:?}", label, e));
    fs::write(&ca_path, ca_data)
        .unwrap_or_else(|e| panic!("[{}] Failed to write CA: {:?}", label, e));

    let uri = format!(
        "mongodb://{},{},{}/?replicaSet={}&tls=true&authMechanism=MONGODB-X509&authSource=$external",
        host1, host2, host3, repl_set
    );

    let mut client_options = ClientOptions::parse(&uri)
        .await
        .unwrap_or_else(|e| panic!("[{}] Failed to parse MongoDB URI: {:?}", label, e));

    client_options.tls = Some(Tls::Enabled(
        TlsOptions::builder()
            .ca_file_path(PathBuf::from(&ca_path))
            .cert_key_file_path(PathBuf::from(&pem_path))
            .build(),
    ));

    info!("[{}] Connecting to replica set '{}'", label, repl_set);

    Client::with_options(client_options)
        .unwrap_or_else(|e| panic!("[{}] Failed to create MongoDB client: {:?}", label, e))
}
