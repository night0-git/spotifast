//! ZeroConf receiver stubs; Connect devices are discovered via `smoothied`.

use sha1::{Digest, Sha1};

#[derive(Clone, Default)]
pub struct ReceiverUpdates(std::sync::Arc<std::sync::Mutex<Option<Vec<Receiver>>>>);

impl ReceiverUpdates {
    pub fn publish(&self, receivers: Vec<Receiver>) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .replace(receivers)
            .is_none()
    }

    pub fn take(&self) -> Option<Vec<Receiver>> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receiver {
    pub name: String,
    pub device_id: Option<String>,
    pub address: std::net::IpAddr,
    pub port: u16,
    pub path: String,
    pub cast: bool,
}

impl Receiver {
    pub fn preference_key(&self) -> Option<String> {
        self.device_id.as_ref().map(|id| {
            if self.cast {
                let endpoint = format!("{id}:{}:{}", self.address, self.port);
                format!("cast-endpoint:{:x}", Sha1::digest(endpoint.as_bytes()))
            } else {
                id.clone()
            }
        })
    }
}

pub fn merge_discovered(current: &mut Vec<Receiver>, discovered: Vec<Receiver>) {
    *current = discovered;
}
