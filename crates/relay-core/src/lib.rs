//! Общее для демона `relayd` и CLI `relay`: адреса, протокол, клиент.

pub mod addr;
pub mod api;
pub mod client;
pub mod duration;
pub mod http;

pub use addr::{Addr, Channel, Role};
