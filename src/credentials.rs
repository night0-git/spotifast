//! Credential storage stubs; OAuth tokens are persisted exclusively by `smoothied`.

use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Slot {
    SharedWeb,
    PersonalWeb,
    Playback,
    SoloistKey,
    ProxyPassword,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProxyPassword {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Unavailable(String),
}

impl Error {
    pub fn proxy_message(&self) -> &str {
        match self {
            Self::Unavailable(msg) => msg.as_str(),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for Error {}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Lease(pub u64);

#[derive(Clone, Debug, Default)]
pub struct Loaded;

pub fn sealed_by_portal() -> bool {
    false
}

pub fn keep_profile(_state: &std::path::Path) -> std::io::Result<()> {
    Ok(())
}

pub fn adopt_profile(_copy: &std::path::Path, _source: &std::path::Path) -> std::io::Result<()> {
    Ok(())
}
