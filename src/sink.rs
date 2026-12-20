//! Audio sink constants; audio playback runs inside `smoothied`.

pub const NO_DEVICE: &str =
    "No audio output device is available. Check your system sound settings.";
pub const DEFAULT_BUFFER_MS: u32 = 100;
pub const BUFFER_MS_RANGE: std::ops::RangeInclusive<u32> = 20..=500;

pub fn name_in_mixers() {}
