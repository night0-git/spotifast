//! Local audio tag stubs; local file decoding is not performed in the GUI.

use std::path::{Path, PathBuf};

pub const ART_SCHEME: &str = "spotifast-local-art:";

pub fn art_url(path: &Path) -> String {
    format!("{ART_SCHEME}{}", path.to_string_lossy())
}

pub fn art_path(url: &str) -> Option<PathBuf> {
    url.strip_prefix(ART_SCHEME).map(PathBuf::from)
}

pub fn picture(_path: &Path) -> Option<Vec<u8>> {
    None
}

pub fn lyrics(_path: &Path) -> Option<crate::lyrics::Lyrics> {
    None
}
