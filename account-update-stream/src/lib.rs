#![cfg(feature = "agave-unstable-api")]
//! Publishes account updates on hydrant's `accounts.update` ring, as an
//! alternative to loading a Geyser plugin into the validator process.
//!
//! The event type, cell format, chunking, publish stamp and per-lane sequence
//! all come from hydrant; this crate binds one hydrant lane per committing
//! thread and counts what it could not publish. A full ring drops the update;
//! the validator never blocks.

#[cfg(feature = "publisher")]
mod example_shims;
#[cfg(feature = "publisher")]
use example_shims::{account, wire};

// hydrant keeps the account event in its example server; include it verbatim so
// a cell format change in hydrant needs only a rebuild here. Its reader-side
// names (prost, yellowstone) resolve to the shims.
#[cfg(feature = "publisher")]
#[allow(dead_code)]
mod account_event {
    use crate::example_shims::{prost, yellowstone_grpc_proto};
    include!("../../../hydrant/examples/solana-geyser/account_event.rs");
}
#[cfg(feature = "publisher")]
mod bench_probe;
#[cfg(feature = "publisher")]
mod fan_out;
#[cfg(feature = "publisher")]
mod notifier;

#[cfg(feature = "publisher")]
pub use {
    account_event::{ACCOUNT_UPDATE_STREAM, AccountHeader, AccountUpdate},
    bench_probe::TimedNotifier,
    fan_out::FanOutNotifier,
    notifier::AccountUpdateStreamNotifier,
};
