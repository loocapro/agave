#![cfg(feature = "agave-unstable-api")]
//! Publishes account updates on an `agave-event-system` stream, as an
//! alternative to loading a Geyser plugin into the validator process.
//!
//! [`AccountUpdateStreamNotifier`] implements the same accounts-db notifier
//! interface as the Geyser plugin manager. Each committing thread publishes on
//! its own lane; an account larger than one cell is split into chunks that are
//! published as one batch, so readers see the whole account or none of it.
//! A full ring drops the update and counts it; the validator never blocks.

mod capture;
mod chunks;
mod event;
mod fan_out;
mod notifier;
mod reader;

pub use {
    capture::{CAPTURE_MAGIC, CaptureReader, CaptureRecord, CaptureWriter},
    chunks::{AccountChunks, AssembledAccount, AssemblyError, CHUNK_CAPACITY, ChunkAssembler},
    event::{ACCOUNT_UPDATE_STREAM, AccountHeader, AccountUpdate, CELL_SIZE},
    fan_out::FanOutNotifier,
    notifier::AccountUpdateStreamNotifier,
    reader::{
        AccountStreamReader, ChunkOutcome, ConnectError, IdlePolicy, IdleStep, LaneAssemblers,
        Received,
    },
};
