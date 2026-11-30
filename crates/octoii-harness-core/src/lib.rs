//! Common contracts for adapters to local coding-agent processes.

mod adapter;
mod continuation;
mod environment;
#[cfg(feature = "process")]
pub mod process;

pub use adapter::*;
pub use continuation::*;
pub use environment::*;
