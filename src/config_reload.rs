//! Classify stable local updates without changing the active cluster contract.

mod lifecycle;
mod source;

pub(crate) use lifecycle::RuntimeStop;
#[cfg(not(test))]
pub(crate) use lifecycle::{Runner, supervise};
#[cfg(not(test))]
pub(crate) use source::FileSource;

use crate::config::{ClusterConfigFingerprint, Config};
use sha2::{Digest, Sha256};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Rejection {
    Unreadable,
    TooLarge,
    Invalid,
    SharedPolicy,
    Secret,
    NodeIdentity,
    AddressProtocol,
    DryRun,
}

impl Rejection {
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::Unreadable => "configuration snapshot is unavailable",
            Self::TooLarge => "configuration exceeds the snapshot size limit",
            Self::Invalid => "configuration or secret file is invalid",
            Self::SharedPolicy => "shared policy requires a coordinated stop",
            Self::Secret => "secret rotation requires a coordinated stop",
            Self::NodeIdentity => "physical node identity requires manual maintenance",
            Self::AddressProtocol => "address marker requires verified manual cleanup",
            Self::DryRun => "dry-run changes require verified manual cleanup",
        }
    }
}

pub(super) enum Observation {
    Active,
    Pending,
    Rejected(Rejection),
    Apply(Arc<Config>),
}

struct Policy {
    active: Arc<Config>,
    fingerprint: ClusterConfigFingerprint,
    revision: [u8; 32],
    pending: Option<([u8; 32], [u8; 32])>,
}

impl Policy {
    fn new(active: Arc<Config>) -> anyhow::Result<Self> {
        let fingerprint = active.cluster_config_fingerprint()?;
        let revision = runtime_revision(&active, fingerprint)?;
        Ok(Self {
            active,
            fingerprint,
            revision,
            pending: None,
        })
    }

    fn observe(&mut self, raw: &[u8], candidate: Result<Arc<Config>, Rejection>) -> Observation {
        let candidate = match candidate {
            Ok(candidate) => candidate,
            Err(reason) => return self.reject(reason),
        };
        if candidate.node_id != self.active.node_id {
            return self.reject(Rejection::NodeIdentity);
        }
        if candidate.address_protocol != self.active.address_protocol {
            return self.reject(Rejection::AddressProtocol);
        }
        if candidate.dry_run != self.active.dry_run {
            return self.reject(Rejection::DryRun);
        }
        if candidate.cluster_secret != self.active.cluster_secret {
            return self.reject(Rejection::Secret);
        }
        let Ok(fingerprint) = candidate.cluster_config_fingerprint() else {
            return self.reject(Rejection::Invalid);
        };
        if fingerprint != self.fingerprint {
            return self.reject(Rejection::SharedPolicy);
        }
        let Ok(revision) = runtime_revision(&candidate, fingerprint) else {
            return self.reject(Rejection::Invalid);
        };
        if revision == self.revision {
            self.pending = None;
            return Observation::Active;
        }
        let key = (Sha256::digest(raw).into(), revision);
        if self.pending == Some(key) {
            return Observation::Apply(candidate);
        }
        self.pending = Some(key);
        Observation::Pending
    }

    fn reject(&mut self, reason: Rejection) -> Observation {
        self.pending = None;
        Observation::Rejected(reason)
    }
}

fn runtime_revision(
    cfg: &Config,
    fingerprint: ClusterConfigFingerprint,
) -> anyhow::Result<[u8; 32]> {
    // #51: shared effective policy plus local effects ignore formatting and unused delays.
    let bytes = serde_json::to_vec(&(
        fingerprint,
        cfg.node_id,
        cfg.raft_listen.parse::<std::net::SocketAddr>()?,
        cfg.client_submit_listen.parse::<std::net::SocketAddr>()?,
        cfg.sorted_vips(),
        &cfg.health.command,
        cfg.health.timeout_ms,
        cfg.submit_timeout_ms,
        cfg.address_protocol,
        cfg.dry_run,
        &cfg.notify,
    ))?;
    Ok(Sha256::digest(bytes).into())
}

#[cfg(test)]
mod tests;
