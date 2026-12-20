//! UI type stubs for Soloist status display.
//!
//! Soloist process management lives exclusively inside `smoothied`.

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use serde::{Deserialize, Serialize};

pub mod install {
    /// Soloist is managed by `smoothied`, so Spotifast's in-app installer stays disabled.
    pub fn supported() -> bool {
        false
    }

    pub fn version_display(version: &str) -> &str {
        version
    }
}

pub mod quality {
    pub const LEVELS: [u8; 4] = [2, 3, 4, 5];

    #[derive(Clone, Copy, Debug, PartialEq)]
    pub struct Prefs {
        pub quality: Option<u8>,
        pub normalize: bool,
    }

    impl Default for Prefs {
        fn default() -> Self {
            Self {
                quality: None,
                normalize: true,
            }
        }
    }

    #[derive(Clone, Debug, Default, PartialEq)]
    pub struct Stream {
        pub uri: String,
        pub codec: String,
        pub bitrate: u32,
        pub average_bitrate: u32,
        pub sample_rate: u32,
        pub sample_format: String,
        pub output: String,
        pub normalization: String,
        pub gain_db: Option<f32>,
    }

    impl Stream {
        pub fn lossless(&self) -> bool {
            matches!(self.codec.as_str(), "flac" | "alac")
        }

        pub fn codec_name(&self) -> String {
            match self.codec.as_str() {
                "vorbis" => "Vorbis".into(),
                "opus" => "Opus".into(),
                other => other.to_ascii_uppercase(),
            }
        }

        pub fn khz(&self) -> String {
            let whole = self.sample_rate / 1000;
            let frac = (self.sample_rate % 1000) / 100;
            if frac == 0 {
                format!("{whole} kHz")
            } else {
                format!("{whole}.{frac} kHz")
            }
        }

        pub fn kbps(&self) -> u32 {
            let bits = if self.average_bitrate > 0 {
                self.average_bitrate
            } else {
                self.bitrate
            };
            bits / 1000
        }

        pub fn bit_depth(&self) -> Option<u32> {
            None
        }

        pub fn label(&self) -> String {
            if self.codec.is_empty() {
                String::new()
            } else if self.lossless() {
                format!("{} {}", self.codec_name(), self.khz())
            } else {
                format!("{} {} kbps", self.codec_name(), self.kbps())
            }
        }
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Key {
    pub account: String,
    pub value: String,
}

impl Key {
    pub fn valid(&self) -> bool {
        !self.account.is_empty()
            && !self.value.is_empty()
            && self.value.len() <= 4096
            && self.value.bytes().all(|b| b.is_ascii_graphic())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Failure {
    Unsupported,
    NotSignedIn,
    InvalidKey,
    KeyStore,
    Download,
    NotReady,
    SlowStart,
    Stopped,
    Unstable,
    AudioLost,
    Expired,
    BadBuild,
    Other(String),
}

impl Failure {
    pub fn retries(&self) -> bool {
        false
    }

    pub fn message(&self, _locale: crate::i18n::Locale) -> Cow<'static, str> {
        match self {
            Self::Expired => Cow::Borrowed("Soloist build has expired in smoothied."),
            Self::Other(error) => Cow::Owned(error.clone()),
            _ => Cow::Borrowed("Soloist is managed by smoothied."),
        }
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for Failure {}

#[derive(Clone, Debug, Default, PartialEq)]
pub enum Status {
    #[default]
    Off,
    Starting,
    NeedsKey,
    Downloading {
        received: u64,
        total: u64,
    },
    Pairing {
        name: String,
        version: String,
    },
    Ready {
        name: String,
        version: String,
        expires: u64,
    },
    Failed(Failure),
}

impl Status {
    pub fn name(&self) -> Option<&str> {
        match self {
            Self::Pairing { name, .. } | Self::Ready { name, .. } => Some(name),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub enum Update {
    Status(Status),
    Audio(bool),
    OutputVolume,
    Changed { queue: bool },
    UpdateReady(String),
    UpdateFailed,
    RolledBack,
    Stream(Option<quality::Stream>),
    Registered,
    KeyNotKept,
}

#[derive(Clone)]
pub struct OutputVolume(Arc<AtomicU8>);

impl Default for OutputVolume {
    fn default() -> Self {
        Self(Arc::new(AtomicU8::new(100)))
    }
}

impl OutputVolume {
    pub fn percent(&self) -> u8 {
        self.0.load(Ordering::Relaxed)
    }

    pub fn set(&self, percent: u8) {
        self.0.store(percent.min(100), Ordering::Relaxed);
    }

    pub fn remembered(&self) -> Option<u8> {
        None
    }

    pub fn remember(&self, _percent: u8) -> bool {
        false
    }

    pub fn route_percent(&self) -> Option<u8> {
        None
    }

    pub fn lead(&self, _percent: u8) {}

    pub fn set_route(&self, _percent: u8) {}

    pub fn clear_route(&self) {}

    pub fn clear_lead(&self) {}
}
