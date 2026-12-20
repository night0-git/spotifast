//! Sonos stub; Connect devices come from `smoothied`.

use crate::api::models::Device;
use crate::zeroconf::Receiver;

pub fn is_sonos(_receiver: &Receiver) -> bool {
    false
}

pub fn device_row(_receiver: &Receiver, _active: bool) -> Option<Device> {
    None
}
