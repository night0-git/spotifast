//! Synced lyrics data models (lyrics fetching will be wired to `smoothied` later).

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default)]
pub struct Query {
    pub title: String,
    pub artist: String,
    pub album: String,
    pub duration_ms: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Line {
    pub at_ms: Option<u32>,
    pub text: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lyrics {
    pub lines: Vec<Line>,
    pub synced: bool,
    pub instrumental: bool,
}

impl Lyrics {
    pub fn active_line(&self, position_ms: u32) -> Option<usize> {
        if !self.synced || self.lines.is_empty() {
            return None;
        }
        let mut active = None;
        for (index, line) in self.lines.iter().enumerate() {
            if let Some(time) = line.at_ms
                && time <= position_ms
            {
                active = Some(index);
            }
        }
        active
    }
}
