mod actions;
mod config;
mod coordinator;
mod daemon;
pub mod error;
#[cfg(unix)]
mod ipc;
mod local;
mod peer;
mod plan;

pub use config::{DEFAULT_PORT, db_path, socket_path};
pub use daemon::run;
pub use local::{join_share_root, register_root, watch_root};
pub use peer::{Identity, connect, listen, load_or_create_identity};
pub use rfsync_protocol::{DeviceId, ShareId};
