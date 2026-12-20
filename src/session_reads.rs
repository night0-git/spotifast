//! Data types for session-level metadata; direct Spotify session reads are removed.

use std::collections::HashMap;

#[derive(Clone, Debug, Default)]
pub struct PageMetadata {
    pub play_counts: HashMap<String, u64>,
    pub upcoming: Option<crate::prerelease::UpcomingRelease>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemovedRow {
    pub uri: String,
    pub position: u32,
    pub copy: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FriendActivity {
    pub user_uri: String,
    pub user_name: String,
    pub image_url: Option<String>,
    pub timestamp_ms: i64,
    pub playing: bool,
    pub track_uri: String,
    pub track_name: String,
    pub artist_uri: Option<String>,
    pub artist_name: String,
    pub album_uri: Option<String>,
    pub cover_url: Option<String>,
    pub context_uri: Option<String>,
    pub context_name: Option<String>,
}
