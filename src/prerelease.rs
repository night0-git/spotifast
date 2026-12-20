//! Countdown-page data structs without protobuf session decoding.

use crate::api::models::{Album, Image, Track};

#[derive(Clone, Debug)]
pub struct UpcomingRelease {
    pub uri: String,
    pub name: String,
    pub images: Vec<Image>,
    pub release_unix: i64,
}

impl UpcomingRelease {
    pub fn is_upcoming(&self, now: i64) -> bool {
        self.release_unix > now
    }
}

#[derive(Clone, Debug, Default)]
pub struct Prerelease {
    pub uri: String,
    pub album: Album,
    pub release_unix: Option<i64>,
    pub read_unix: Option<i64>,
    pub tracks: Vec<Option<Track>>,
    pub saved: Option<bool>,
    pub saving: bool,
    pub save_error: Option<String>,
    pub color: Option<[u8; 3]>,
    pub artist_image: Option<String>,
}

impl Prerelease {
    pub fn released_since_read(&self, _now: i64) -> bool {
        false
    }

    pub fn countdown(&self, _now: i64) -> Option<[i64; 4]> {
        None
    }
}
