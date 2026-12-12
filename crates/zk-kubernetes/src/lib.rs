//! Kubernetes API operations for the ZooKeeper controller.

mod apply;
mod credentials;
mod lease;
mod managed_fields;
mod operations;

pub use apply::controller_ref;
pub use credentials::OperatorCredential;
pub use lease::{
    LEADER_ELECTION_ID, LEASE_DURATION, LeaseCandidate, LeaseOutcome, RENEW_DEADLINE, RETRY_PERIOD,
};
pub use operations::{EvictionOutcome, FinalizeOutcome, Kubernetes};

use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::Error as KubeError;

pub const FIELD_MANAGER: &str = "zookeeper-operator";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Api(#[from] KubeError),
    #[error(transparent)]
    Serialization(#[from] serde_json::Error),
    #[error(transparent)]
    StatusPatch(#[from] zk_controller::StatusPatchError),
    #[error("{0}")]
    Policy(String),
    /// An object exists but is not owned by this cluster, or its ownership
    /// cannot be verified. Retry only after the ownership is resolved.
    #[error("{0}")]
    OwnershipConflict(String),
    /// A required external object is missing or not ready. Retry with backoff.
    #[error("{0}")]
    DependencyUnavailable(String),
    /// The spec or a referenced object cannot produce a valid configuration.
    /// Retry only after the input changes.
    #[error("{0}")]
    InvalidConfiguration(String),
    #[error("{action} {kind} {name}: {source}")]
    Write {
        action: &'static str,
        kind: &'static str,
        name: String,
        #[source]
        source: KubeError,
    },
}

impl Error {
    /// Stable classification for logs and retry policy. The rendered message
    /// remains the frozen status contract; only this label is new.
    pub fn category(&self) -> &'static str {
        match self {
            Self::Api(_) | Self::Write { .. } => "kubernetes",
            Self::OwnershipConflict(_) => "ownership_conflict",
            Self::DependencyUnavailable(_) => "dependency_unavailable",
            Self::InvalidConfiguration(_) => "invalid_configuration",
            Self::Serialization(_) => "serialization",
            Self::StatusPatch(_) => "status",
            Self::Policy(_) => "policy",
        }
    }
}

fn namespace(meta: &ObjectMeta) -> Result<&str, Error> {
    metadata_value(meta.namespace.as_deref(), "namespace")
}

fn name(meta: &ObjectMeta) -> Result<&str, Error> {
    metadata_value(meta.name.as_deref(), "name")
}

fn uid(meta: &ObjectMeta) -> Result<&str, Error> {
    metadata_value(meta.uid.as_deref(), "UID")
}

fn metadata_value<'a>(value: Option<&'a str>, field: &str) -> Result<&'a str, Error> {
    value
        .filter(|value| !value.is_empty())
        .ok_or_else(|| Error::Policy(format!("Kubernetes object is missing metadata {field}")))
}

fn code(error: &KubeError) -> Option<u16> {
    match error {
        KubeError::Api(status) => Some(status.code),
        _ => None,
    }
}
