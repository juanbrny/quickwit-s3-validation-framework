//! The S3 operations BYOC sends, with the `storage.s3` settings of a flavor.
//!
//! This is the same library BYOC uses (`aws-sdk-s3`), so the requests on the
//! wire match BYOC's more closely than boto3 can. The rules follow
//! `src/qw_s3_client.py`, which the compatibility checks still use:
//!
//! * a split below the multipart threshold (128 MiB) is one `PutObject`;
//!   at or above it, a multipart upload, unless multipart is disabled;
//! * `checksum_algorithm` decides the only checksum sent on a single upload;
//! * bulk delete is one `DeleteObjects` request, or one `DeleteObject` per
//!   key when the flavor disables it.

use crate::config::{Connection, StorageSettings};
use aws_credential_types::Credentials;
use aws_sdk_s3::config::{
    BehaviorVersion, Region, RequestChecksumCalculation, ResponseChecksumValidation,
};
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{ChecksumAlgorithm, CompletedMultipartUpload, CompletedPart, Delete, ObjectIdentifier};
use aws_sdk_s3::Client;
use aws_smithy_http_client::tls::{self, TlsContext, TrustStore};
use aws_smithy_runtime_api::client::dns::{DnsFuture, ResolveDns, ResolveDnsError};
use aws_smithy_runtime_api::client::interceptors::context::InterceptorContext;
use aws_smithy_runtime_api::client::retries::classifiers::{ClassifyRetry, RetryAction};
use aws_smithy_types::retry::RetryConfig;
use aws_smithy_types::timeout::TimeoutConfig;
use base64::Engine;
use bytes::Bytes;
use md5::{Digest, Md5};
use std::error::Error;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

/// What one request did. `runner_fault` marks a limit of the test machine,
/// such as running out of open files. That is never the storage's fault.
#[derive(Debug)]
pub struct Outcome {
    pub op: &'static str,
    pub ok: bool,
    pub latency_s: f64,
    pub bytes: u64,
    pub error: Option<String>,
    pub runner_fault: bool,
}

impl Outcome {
    fn ok(op: &'static str, started: Instant, bytes: u64) -> Self {
        Outcome { op, ok: true, latency_s: started.elapsed().as_secs_f64(), bytes, error: None, runner_fault: false }
    }

    fn failed(op: &'static str, started: Instant, bytes: u64, failure: Failure) -> Self {
        Outcome {
            op,
            ok: false,
            latency_s: started.elapsed().as_secs_f64(),
            bytes,
            error: Some(failure.code),
            runner_fault: failure.runner_fault,
        }
    }
}

pub struct Failure {
    pub code: String,
    pub runner_fault: bool,
}

fn out_of_files(error: &(dyn Error + 'static)) -> bool {
    let mut seen: Option<&(dyn Error + 'static)> = Some(error);
    let mut depth = 0;
    while let Some(e) = seen {
        if let Some(io) = e.downcast_ref::<std::io::Error>()
            && (io.raw_os_error() == Some(libc::EMFILE) || io.raw_os_error() == Some(libc::ENFILE)) {
                return true;
            }
        if e.to_string().contains("Too many open files") {
            return true;
        }
        seen = e.source();
        depth += 1;
        if depth > 16 {
            break;
        }
    }
    false
}

/// Name an error the way the report expects. A service error keeps its S3
/// code, for example `SlowDown` or `NoSuchKey`, because the report counts
/// throttling by that code. Other errors get a fixed name for their kind.
fn classify<E>(error: &SdkError<E, aws_sdk_s3::config::http::HttpResponse>) -> Failure
where
    E: ProvideErrorMetadata + Error + Send + Sync + 'static,
{
    let runner_fault = out_of_files(error);
    let code = match error {
        SdkError::ServiceError(_) => error
            .code()
            .map(str::to_string)
            .or_else(|| error.raw_response().map(|r| r.status().as_u16().to_string()))
            .unwrap_or_else(|| "ServiceError".into()),
        SdkError::TimeoutError(_) => "TimeoutError".into(),
        SdkError::DispatchFailure(d) if d.is_timeout() => "ConnectTimeoutError".into(),
        SdkError::DispatchFailure(_) => "ConnectionError".into(),
        SdkError::ResponseError(_) => error
            .raw_response()
            .map(|r| r.status().as_u16().to_string())
            .unwrap_or_else(|| "ResponseError".into()),
        SdkError::ConstructionFailure(_) => "ConstructionFailure".into(),
        _ => "UnknownError".into(),
    };
    let code = if runner_fault { "TooManyOpenFiles".into() } else { code };
    explain_once(&code, error);
    Failure { code, runner_fault }
}

/// Print the full cause of the first error of each kind. The result files
/// keep only a short name such as `ConnectionError`, which the report counts.
/// That name alone does not tell an operator why a connection failed.
fn explain_once(code: &str, error: &(dyn Error + 'static)) {
    static SEEN: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
    let mut seen = SEEN.lock().unwrap();
    if seen.iter().any(|c| c == code) {
        return;
    }
    seen.push(code.to_string());
    eprintln!("load engine: first {code}: {}", aws_smithy_types::error::display::DisplayErrorContext(error));
}

fn stream_failure(error: &(dyn Error + 'static)) -> Failure {
    let runner_fault = out_of_files(error);
    let code = if runner_fault { "TooManyOpenFiles" } else { "ResponseStreamError" };
    explain_once(code, error);
    Failure { code: code.into(), runner_fault }
}

/// Attempts of a GET whose body fails partway. The same 3 attempts as the SDK retries.
const GET_MAX_ATTEMPTS: u32 = 3;

/// The delay before the next attempt: a random time up to 1 second, then up to 2 seconds,
/// as in the standard retry mode of the SDK.
fn retry_delay(attempt: u32) -> Duration {
    Duration::from_secs_f64(rand::random::<f64>() * f64::from(1u32 << (attempt - 1).min(4)))
}

/// Reads a whole response body. Returns the bytes read, also on a failure.
async fn read_body(mut body: ByteStream) -> Result<u64, (u64, Failure)> {
    let mut bytes = 0u64;
    loop {
        match body.try_next().await {
            Ok(Some(chunk)) => bytes += chunk.len() as u64,
            Ok(None) => return Ok(bytes),
            Err(e) => return Err((bytes, stream_failure(&e))),
        }
    }
}

pub struct Store {
    client: Client,
    bucket: String,
    settings: StorageSettings,
    permits: Arc<Semaphore>,
}

/// When the SDK computes a checksum. A flavor with `crc32c` asks for that checksum on every
/// upload, so the SDK must compute it: with `WhenRequired`, it sends the algorithm name without
/// the value, and real AWS S3 refuses the request (a mock server does not). Other flavors send no
/// checksum the SDK would add on its own.
pub fn checksum_calculation(settings: &StorageSettings) -> RequestChecksumCalculation {
    if settings.checksum_algorithm == "crc32c" {
        RequestChecksumCalculation::WhenSupported
    } else {
        RequestChecksumCalculation::WhenRequired
    }
}

/// Retries HTTP 429 (Too Many Requests) as a throttling error.
///
/// AWS S3 asks a client to slow down with 503 SlowDown, and the SDK retries
/// that. Some stores answer 429 TooManyRequests instead, for example Oracle
/// Cloud Infrastructure (OCI) Object Storage. The SDK does not retry 429 on
/// its own. BYOC retries it from version 0.1.38, so the engine does too.
/// Otherwise the test is stricter than BYOC on those stores.
#[derive(Debug)]
pub struct TooManyRequests;

impl ClassifyRetry for TooManyRequests {
    fn classify_retry(&self, ctx: &InterceptorContext) -> RetryAction {
        match ctx.response() {
            Some(response) if response.status().as_u16() == 429 => RetryAction::throttling_error(),
            _ => RetryAction::NoActionIndicated,
        }
    }

    fn name(&self) -> &'static str {
        "HTTP 429 Too Many Requests"
    }
}

pub fn build_client(connection: &Connection, settings: &StorageSettings) -> Result<Client, String> {
    let trust = match &connection.ca_bundle {
        // Like boto3's `verify=<path>`: the bundle replaces the system roots.
        Some(path) => {
            let pem = std::fs::read(path).map_err(|e| format!("cannot read the CA bundle {path}: {e}"))?;
            TrustStore::empty().with_native_roots(false).with_pem_certificate(pem)
        }
        None => TrustStore::empty().with_native_roots(true),
    };
    let tls_context = TlsContext::builder()
        .with_trust_store(trust)
        .build()
        .map_err(|e| format!("cannot set up TLS: {e}"))?;
    let builder = aws_smithy_http_client::Builder::new()
        .tls_provider(tls::Provider::Rustls(tls::rustls_provider::CryptoMode::Ring))
        .tls_context(tls_context);
    // With node addresses, every connection to the endpoint host goes to one of
    // them. The request keeps the normal host name, so the certificate and the
    // signature stay valid. Every other lookup is cached for a short time.
    let node = if connection.node_addresses.is_empty() {
        None
    } else {
        let host = endpoint_host(connection.endpoint.as_deref())
            .ok_or("node addresses need an endpoint with a host name")?;
        Some(NodeResolver::new(host, &connection.node_addresses)?)
    };
    let http = builder.build_with_resolver(EngineResolver::new(node));
    let credentials = Credentials::new(
        &connection.access_key,
        &connection.secret_key,
        connection.session_token.clone(),
        None,
        "byoc-validation",
    );
    let mut config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new(connection.region.clone()))
        .credentials_provider(credentials)
        .http_client(http)
        .force_path_style(settings.force_path_style)
        // The SDK adds a CRC32 checksum to every upload by default. With
        // `WhenRequired`, only the checksum the flavor selects is sent. This
        // is the same rule `boto_config()` applies on the Python side.
        .request_checksum_calculation(checksum_calculation(settings))
        .response_checksum_validation(ResponseChecksumValidation::WhenRequired)
        // Three attempts in standard mode, the same as the Python engine.
        .retry_config(RetryConfig::standard().with_max_attempts(3))
        .retry_classifier(TooManyRequests)
        .timeout_config(
            TimeoutConfig::builder()
                .connect_timeout(Duration::from_secs(10))
                .read_timeout(Duration::from_secs(60))
                .build(),
        );
    if let Some(endpoint) = &connection.endpoint {
        config = config.endpoint_url(endpoint);
    }
    Ok(Client::from_conf(config.build()))
}

/// The host name of an endpoint URL, without scheme, port or path.
pub fn endpoint_host(endpoint: Option<&str>) -> Option<String> {
    let rest = endpoint?.split_once("://").map(|(_, r)| r)?;
    let authority = rest.split('/').next()?;
    let host = authority.rsplit_once('@').map(|(_, h)| h).unwrap_or(authority);
    let host = if let Some(stripped) = host.strip_prefix('[') { stripped.split(']').next()? } else { host.split(':').next()? };
    if host.is_empty() { None } else { Some(host.to_string()) }
}

/// Send every connection to the endpoint host to one of a fixed list of node
/// addresses, taking them in turn. One address is the node probe (stage S5).
/// Several addresses spread the connections over every front-end node, for a
/// store with no load balancer.
#[derive(Debug, Clone)]
pub struct NodeResolver {
    host: String,
    addresses: Arc<Vec<std::net::IpAddr>>,
    next: Arc<std::sync::atomic::AtomicUsize>,
}

impl NodeResolver {
    pub fn new(host: String, addresses: &[String]) -> Result<Self, String> {
        let parsed = addresses
            .iter()
            .map(|a| a.parse::<std::net::IpAddr>().map_err(|_| format!("{a:?} is not an IP address")))
            .collect::<Result<Vec<_>, _>>()?;
        if parsed.is_empty() {
            return Err("node addresses must not be empty".into());
        }
        Ok(NodeResolver { host, addresses: Arc::new(parsed), next: Arc::new(std::sync::atomic::AtomicUsize::new(0)) })
    }

    /// The addresses for the next connection, the next node first.
    pub fn rotate(&self) -> Vec<std::net::IpAddr> {
        let start = self.next.fetch_add(1, Ordering::Relaxed) % self.addresses.len();
        (0..self.addresses.len()).map(|i| self.addresses[(start + i) % self.addresses.len()]).collect()
    }

    pub fn serves(&self, name: &str) -> bool {
        name == self.host || name.strip_suffix(&self.host).is_some_and(|rest| rest.ends_with('.'))
    }
}


/// How long the engine keeps a DNS answer. Short, so a store that changes its addresses is followed.
const DNS_TTL: Duration = Duration::from_secs(30);

/// The resolver of every connection of the engine.
///
/// A real BYOC node sits behind a caching DNS service (node-local DNS in Kubernetes). A test
/// machine often does not, and each new connection then waits for a lookup. At 18,000 requests
/// per second the resolver of a cloud network refuses lookups ("Name or service not known"), and
/// the test would measure the resolver, not the storage. So the engine keeps each answer for
/// `DNS_TTL`, and takes the addresses it holds in turn, to spread the connections.
#[derive(Debug, Clone)]
pub struct EngineResolver {
    node: Option<NodeResolver>,
    cache: Arc<std::sync::Mutex<std::collections::HashMap<String, (Instant, Vec<std::net::IpAddr>)>>>,
    next: Arc<std::sync::atomic::AtomicUsize>,
}

impl EngineResolver {
    pub fn new(node: Option<NodeResolver>) -> Self {
        EngineResolver { node, cache: Default::default(), next: Default::default() }
    }

    /// The cached addresses of a name, if they are still fresh, taken in turn.
    fn cached(&self, name: &str) -> Option<Vec<std::net::IpAddr>> {
        let cache = self.cache.lock().unwrap();
        let (at, addresses) = cache.get(name)?;
        if at.elapsed() > DNS_TTL || addresses.is_empty() {
            return None;
        }
        let start = self.next.fetch_add(1, Ordering::Relaxed) % addresses.len();
        Some((0..addresses.len()).map(|i| addresses[(start + i) % addresses.len()]).collect())
    }
}

impl ResolveDns for EngineResolver {
    fn resolve_dns<'a>(&'a self, name: &'a str) -> DnsFuture<'a> {
        if let Some(node) = self.node.as_ref().filter(|n| n.serves(name)) {
            return DnsFuture::ready(Ok(node.rotate()));
        }
        if let Some(addresses) = self.cached(name) {
            return DnsFuture::ready(Ok(addresses));
        }
        DnsFuture::new(async move {
            let found: Vec<std::net::IpAddr> = tokio::net::lookup_host((name, 0))
                .await
                .map_err(ResolveDnsError::new)?
                .map(|a| a.ip())
                .collect();
            self.cache.lock().unwrap().insert(name.to_string(), (Instant::now(), found));
            Ok(self.cached(name).unwrap_or_default())
        })
    }
}

pub fn md5_base64(data: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(Md5::digest(data))
}

impl Store {
    pub fn new(client: Client, bucket: String, settings: StorageSettings) -> Self {
        let permits = Arc::new(Semaphore::new(settings.max_concurrency.max(1)));
        Store { client, bucket, settings, permits }
    }

    /// Upload one split. `md5` is precomputed off the async threads when the
    /// flavor needs it, because hashing 200 MB takes a while.
    pub async fn put_split(&self, key: &str, data: Bytes, md5: Option<String>) -> Outcome {
        let size = data.len() as u64;
        if self.settings.disable_multipart_upload || size < self.settings.multipart_threshold_bytes {
            let _permit = self.permits.acquire().await;
            let started = Instant::now();
            let mut request = self.client.put_object().bucket(&self.bucket).key(key).body(ByteStream::from(data));
            match self.settings.checksum_algorithm.as_str() {
                "crc32c" => request = request.checksum_algorithm(ChecksumAlgorithm::Crc32C),
                "md5" => request = request.set_content_md5(md5),
                _ => {}
            }
            return match request.send().await {
                Ok(_) => Outcome::ok("put_object", started, size),
                Err(e) => Outcome::failed("put_object", started, size, classify(&e)),
            };
        }
        self.multipart(key, data).await
    }

    async fn multipart(&self, key: &str, data: Bytes) -> Outcome {
        let size = data.len() as u64;
        let started = Instant::now();
        let created = {
            let _permit = self.permits.acquire().await;
            self.client.create_multipart_upload().bucket(&self.bucket).key(key).send().await
        };
        let upload_id = match created {
            Ok(r) => r.upload_id.unwrap_or_default(),
            Err(e) => return Outcome::failed("multipart_upload", started, size, classify(&e)),
        };
        let part = self.settings.multipart_part_bytes.max(5 * 1024 * 1024) as usize;
        let ranges: Vec<(i32, usize, usize)> = (0..data.len())
            .step_by(part)
            .enumerate()
            .map(|(i, offset)| (i as i32 + 1, offset, (offset + part).min(data.len())))
            .collect();
        // BYOC uploads parts concurrently. A storage system that serializes
        // concurrent UploadPart calls would slow every large upload.
        let limit = Arc::new(Semaphore::new(self.settings.multipart_concurrency.max(1)));
        let uploads = ranges.iter().map(|&(number, start, end)| {
            let limit = limit.clone();
            let body = data.slice(start..end);
            let upload_id = upload_id.clone();
            async move {
                let _slot = limit.acquire().await;
                let _permit = self.permits.acquire().await;
                self.client
                    .upload_part()
                    .bucket(&self.bucket)
                    .key(key)
                    .upload_id(upload_id)
                    .part_number(number)
                    .body(ByteStream::from(body))
                    .send()
                    .await
                    .map(|r| CompletedPart::builder().part_number(number).set_e_tag(r.e_tag).build())
            }
        });
        let mut parts = Vec::with_capacity(ranges.len());
        for result in futures::future::join_all(uploads).await {
            match result {
                Ok(p) => parts.push(p),
                Err(e) => {
                    self.abort(key, &upload_id).await;
                    return Outcome::failed("multipart_upload", started, size, classify(&e));
                }
            }
        }
        let completed = {
            let _permit = self.permits.acquire().await;
            self.client
                .complete_multipart_upload()
                .bucket(&self.bucket)
                .key(key)
                .upload_id(&upload_id)
                .multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(parts)).build())
                .send()
                .await
        };
        match completed {
            Ok(_) => Outcome::ok("multipart_upload", started, size),
            Err(e) => {
                self.abort(key, &upload_id).await;
                Outcome::failed("multipart_upload", started, size, classify(&e))
            }
        }
    }

    async fn abort(&self, key: &str, upload_id: &str) {
        let _ = self.client.abort_multipart_upload().bucket(&self.bucket).key(key).upload_id(upload_id).send().await;
    }

    /// Read a whole split, as a merge does. The body is counted and dropped.
    pub async fn get_full(&self, key: &str) -> Outcome {
        self.get("get_object_full", key, None).await
    }

    /// Read a byte range, as a search does. `end` is inclusive.
    pub async fn get_range(&self, op: &'static str, key: &str, start: u64, end: u64) -> Outcome {
        self.get(op, key, Some(format!("bytes={start}-{end}"))).await
    }

    async fn get(&self, op: &'static str, key: &str, range: Option<String>) -> Outcome {
        let _permit = self.permits.acquire().await;
        let started = Instant::now();
        let mut attempt = 1;
        loop {
            let response = match self.client.get_object().bucket(&self.bucket).key(key).set_range(range.clone()).send().await {
                Ok(r) => r,
                Err(e) => return Outcome::failed(op, started, 0, classify(&e)),
            };
            match read_body(response.body).await {
                Ok(bytes) => return Outcome::ok(op, started, bytes),
                Err((bytes, failure)) => {
                    // A read that fails partway is sent again, as BYOC does from version
                    // 0.1.38. The latency covers every attempt, as BYOC sees it.
                    if failure.runner_fault || attempt >= GET_MAX_ATTEMPTS {
                        return Outcome::failed(op, started, bytes, failure);
                    }
                    tokio::time::sleep(retry_delay(attempt)).await;
                    attempt += 1;
                }
            }
        }
    }

    /// Delete the inputs of a merge, as the garbage collector does.
    pub async fn delete_batch(&self, keys: &[String]) -> Outcome {
        let _permit = self.permits.acquire().await;
        let started = Instant::now();
        if self.settings.disable_multi_object_delete {
            let mut failure = None;
            for key in keys {
                if let Err(e) = self.client.delete_object().bucket(&self.bucket).key(key).send().await {
                    failure.get_or_insert(classify(&e));
                }
            }
            return match failure {
                None => Outcome::ok("delete_object_loop", started, 0),
                Some(f) => Outcome::failed("delete_object_loop", started, 0, f),
            };
        }
        let objects: Vec<ObjectIdentifier> = keys
            .iter()
            .filter_map(|k| ObjectIdentifier::builder().key(k).build().ok())
            .collect();
        let delete = match Delete::builder().set_objects(Some(objects)).quiet(true).build() {
            Ok(d) => d,
            Err(_) => return Outcome::failed("delete_objects_bulk", started, 0, Failure { code: "ConstructionFailure".into(), runner_fault: false }),
        };
        match self.client.delete_objects().bucket(&self.bucket).delete(delete).send().await {
            Ok(r) if r.errors().is_empty() => Outcome::ok("delete_objects_bulk", started, 0),
            Ok(r) => {
                let code = r.errors()[0].code().unwrap_or("DeleteError").to_string();
                Outcome::failed("delete_objects_bulk", started, 0, Failure { code, runner_fault: false })
            }
            Err(e) => Outcome::failed("delete_objects_bulk", started, 0, classify(&e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn flavor(checksum: &str) -> StorageSettings {
        StorageSettings {
            force_path_style: false,
            disable_multi_object_delete: false,
            disable_multipart_upload: false,
            checksum_algorithm: checksum.into(),
            multipart_threshold_bytes: 1,
            multipart_part_bytes: 1,
            multipart_concurrency: 1,
            max_concurrency: 1,
        }
    }

    #[test]
    fn a_crc32c_flavor_has_the_sdk_compute_the_checksum() {
        assert!(matches!(checksum_calculation(&flavor("crc32c")), RequestChecksumCalculation::WhenSupported));
        assert!(matches!(checksum_calculation(&flavor("md5")), RequestChecksumCalculation::WhenRequired));
        assert!(matches!(checksum_calculation(&flavor("disabled")), RequestChecksumCalculation::WhenRequired));
    }

    #[test]
    fn the_host_of_an_endpoint_has_no_scheme_port_or_path() {
        assert_eq!(endpoint_host(Some("https://s3.example.test:9000/x")).as_deref(), Some("s3.example.test"));
        assert_eq!(endpoint_host(Some("http://127.0.0.1:9100")).as_deref(), Some("127.0.0.1"));
        assert_eq!(endpoint_host(Some("http://[::1]:9100")).as_deref(), Some("::1"));
        assert_eq!(endpoint_host(Some("not a url")), None);
        assert_eq!(endpoint_host(None), None);
    }

    #[test]
    fn connections_take_the_node_addresses_in_turn() {
        let r = NodeResolver::new("s3.example.test".into(), &["10.0.0.1".into(), "10.0.0.2".into(), "10.0.0.3".into()]).unwrap();
        let firsts: Vec<String> = (0..6).map(|_| r.rotate()[0].to_string()).collect();
        assert_eq!(firsts, ["10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.1", "10.0.0.2", "10.0.0.3"]);
        assert_eq!(r.rotate().len(), 3, "the other nodes stay as a fallback");
    }

    #[test]
    fn the_node_resolver_serves_the_endpoint_host_and_its_bucket_names_only() {
        let r = NodeResolver::new("s3.example.test".into(), &["10.0.0.1".into()]).unwrap();
        assert!(r.serves("s3.example.test"));
        assert!(r.serves("bucket.s3.example.test"), "virtual-hosted style adds the bucket name");
        assert!(!r.serves("evil-s3.example.test"));
        assert!(!r.serves("example.test"));
    }

    #[tokio::test]
    async fn a_dns_answer_is_kept_and_taken_in_turn() {
        let resolver = EngineResolver::new(None);
        // A name that cannot be resolved: only the cache can answer.
        let addresses: Vec<std::net::IpAddr> = vec!["10.0.0.1".parse().unwrap(), "10.0.0.2".parse().unwrap()];
        resolver.cache.lock().unwrap().insert("store.invalid".into(), (Instant::now(), addresses));
        let first = resolver.resolve_dns("store.invalid").await.unwrap();
        let second = resolver.resolve_dns("store.invalid").await.unwrap();
        assert_eq!(first[0].to_string(), "10.0.0.1");
        assert_eq!(second[0].to_string(), "10.0.0.2", "the next connection starts with the next address");
        assert_eq!(first.len(), 2);
    }

    #[tokio::test]
    async fn an_old_dns_answer_is_looked_up_again() {
        let resolver = EngineResolver::new(None);
        let old = Instant::now() - DNS_TTL - Duration::from_secs(1);
        resolver.cache.lock().unwrap().insert("store.invalid".into(), (old, vec!["10.0.0.1".parse().unwrap()]));
        assert!(resolver.resolve_dns("store.invalid").await.is_err(), "the stale answer is not used");
    }

    #[tokio::test]
    async fn the_node_address_wins_over_the_cache_for_the_endpoint_host() {
        let node = NodeResolver::new("s3.example.test".into(), &["10.9.9.9".into()]).unwrap();
        let resolver = EngineResolver::new(Some(node));
        assert_eq!(resolver.resolve_dns("bucket.s3.example.test").await.unwrap()[0].to_string(), "10.9.9.9");
    }

    fn classify_status(status: u16) -> RetryAction {
        use aws_smithy_runtime_api::client::interceptors::context::Input;
        use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
        use aws_smithy_runtime_api::http::StatusCode;
        use aws_smithy_types::body::SdkBody;
        let mut ctx = InterceptorContext::new(Input::erase(()));
        ctx.set_response(HttpResponse::new(StatusCode::try_from(status).unwrap(), SdkBody::empty()));
        TooManyRequests.classify_retry(&ctx)
    }

    #[test]
    fn http_429_is_retried_as_throttling() {
        assert_eq!(classify_status(429), RetryAction::throttling_error());
        for status in [200, 206, 403, 404, 500, 503] {
            assert_eq!(classify_status(status), RetryAction::NoActionIndicated, "{status}");
        }
    }

    /// A server that cuts the body of the first `cut` GETs after 10 of 100 bytes, then answers in full.
    async fn cutting_server(cut: usize) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = seen.clone();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
                tokio::spawn(async move {
                    let mut request = vec![0u8; 8192];
                    let _ = socket.read(&mut request).await;
                    let head = "HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n";
                    let body = if n <= cut { vec![b'x'; 10] } else { vec![b'x'; 100] };
                    let _ = socket.write_all(head.as_bytes()).await;
                    let _ = socket.write_all(&body).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        (address, seen)
    }

    async fn store_for(endpoint: String) -> Store {
        let connection = Connection {
            endpoint: Some(endpoint),
            region: "us-east-1".into(),
            access_key: "testing".into(),
            secret_key: "testing".into(),
            session_token: None,
            bucket: "bucket".into(),
            prefix: "p".into(),
            ca_bundle: None,
            node_addresses: vec![],
        };
        let settings = flavor("disabled");
        Store::new(build_client(&connection, &settings).unwrap(), "bucket".into(), settings)
    }

    #[tokio::test]
    async fn a_read_cut_partway_is_sent_again() {
        let (endpoint, seen) = cutting_server(2).await;
        let outcome = store_for(endpoint).await.get_full("key").await;
        assert!(outcome.ok, "{outcome:?}");
        assert_eq!(seen.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn a_read_cut_every_time_fails_after_three_attempts() {
        let (endpoint, seen) = cutting_server(100).await;
        let outcome = store_for(endpoint).await.get_full("key").await;
        assert!(!outcome.ok);
        assert_eq!(seen.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn a_bad_node_address_is_refused() {
        assert!(NodeResolver::new("h".into(), &["not-an-ip".into()]).unwrap_err().contains("not an IP address"));
        assert!(NodeResolver::new("h".into(), &[]).is_err());
    }
}
