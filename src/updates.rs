//! Self-update stubs; Spotifast's GitHub self-updater is disabled in Smoothie builds.

use std::time::Duration;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
pub const CHECK_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);
pub const INSTALLER: &str = "curl -fsSL https://spotifast.rocks/install | sh";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Offer {
    Automatic,
    Manual,
    Ignore,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Stable,
    Prerelease,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Source;

impl Source {
    pub fn is_github(&self) -> bool {
        true
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub from: String,
    pub to: String,
}

impl Receipt {
    pub fn acknowledge(&self) -> Result<(), String> {
        Ok(())
    }
}

pub struct Launch;

impl Launch {
    pub const RESTART_TO_FINISH: &str = "restart-to-finish";
}

pub mod policy {
    pub fn newest_run(current: &str, saved: Option<&str>) -> String {
        saved.unwrap_or(current).to_owned()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Release {
    pub version: String,
    pub url: String,
    pub kind: Kind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Prepared {
    pub version: String,
}

impl Prepared {
    pub fn version(&self) -> &str {
        &self.version
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum DownloadState {
    #[default]
    Idle,
    Downloading {
        received: u64,
        total: u64,
    },
    Ready(Box<Prepared>),
    Installing,
    Failed(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Installation {
    SelfUpdating,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Manager {
    Aur,
    Pacman,
    Apt,
    Dnf,
    Zypper,
    Homebrew,
    HomebrewCask,
    Snap,
    Nix,
    Cargo,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notice {
    pub reason: String,
    pub route: Option<Route>,
}

impl Notice {
    pub fn failed(error: impl Into<String>) -> Self {
        Self {
            reason: error.into(),
            route: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    Managed {
        manager: Manager,
        command: Option<String>,
    },
    Repository {
        from: Origin,
    },
    FlatpakBundle {
        download: String,
        command: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    Download,
    Copr,
}

impl Route {
    pub fn command(&self) -> Option<&str> {
        match self {
            Self::Managed { command, .. } => command.as_deref(),
            Self::Repository { .. } => Some(INSTALLER),
            Self::FlatpakBundle { command, .. } => Some(command),
        }
    }

    pub fn download(&self) -> Option<&str> {
        match self {
            Self::FlatpakBundle { download, .. } => Some(download),
            Self::Managed { .. } | Self::Repository { .. } => None,
        }
    }
}

pub type Support = Result<Installation, Notice>;

pub fn offer(_release: &str, _automatic: bool, _newest_run: Option<&str>) -> Offer {
    Offer::Ignore
}

pub fn install_kept(_automatic: bool, _newest_run: Option<&str>, _arguments: Vec<String>) -> bool {
    false
}

pub fn forget_updater() {}
