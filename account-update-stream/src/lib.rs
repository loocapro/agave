#![cfg(feature = "agave-unstable-api")]
//! Publishes account updates on hydrant's `accounts.update` ring, as an
//! alternative to loading a Geyser plugin into the validator process.
//!
//! The event type, cell format, chunking, publish stamp and per-lane sequence
//! all come from hydrant; this crate binds one hydrant lane per committing
//! thread and counts what it could not publish. A full ring drops the update;
//! the validator never blocks.

mod fan_out;
mod notifier;

use solana_hydrant::account_event;
pub use {
    account_event::{ACCOUNT_UPDATE_STREAM, AccountHeader, AccountUpdate},
    fan_out::FanOutNotifier,
    notifier::AccountUpdateStreamNotifier,
};
