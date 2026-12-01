//! The connection and storage settings that `run_validation.py synthetic` sends on standard input.
//!
//! Credentials come on standard input, never on the command line, where other users of the machine could read
//! them.

use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct Connection {
    pub endpoint: Option<String>,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
    pub bucket: String,
    /// Every object this run writes lives under this prefix.
    pub prefix: String,
    /// A private certificate authority (CA) bundle, in PEM format.
    pub ca_bundle: Option<String>,
    /// Send every connection to the endpoint host to these front-end node
    /// addresses, in turn. The request keeps the normal host name.
    #[serde(default)]
    pub node_addresses: Vec<String>,
}

/// The `storage.s3` settings of the flavor under test.
#[derive(Debug, Clone, Deserialize)]
pub struct StorageSettings {
    pub force_path_style: bool,
    pub disable_multi_object_delete: bool,
    pub disable_multipart_upload: bool,
    /// `crc32c`, `md5` or `disabled`.
    pub checksum_algorithm: String,
    pub multipart_threshold_bytes: u64,
    pub multipart_part_bytes: u64,
    pub multipart_concurrency: usize,
    pub max_concurrency: usize,
}
