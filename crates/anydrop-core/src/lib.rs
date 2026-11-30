pub mod clipboard;
pub mod compress;
pub mod config;
pub mod crypto;
pub mod discovery;
pub mod engine;
pub mod protocol;
pub mod transfer;

pub use engine::{
    AnyDropEngine, EngineEvent, EngineOptions, LocalNodeStatus, PeerView, TransferRecord,
    TransferStatus,
};

pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}
