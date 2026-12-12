//! The flight recording's header reader and commit gate — the one
//! reader every tape consumer in the tree uses (the crate's own
//! flight-recorder test path and the example's tape layer alike).
//! Un-gated: reading a recording's header is inert without the
//! recorder, and the deep-read commit gate lives here so both sides
//! agree on every verdict.

use serde_json::Value;

use crate::disk::{Disk, std_disk};
use std::path::Path;

/// The commit hash this build was compiled from; the reader path refuses
/// anything else. Stamped by the build script in every build shape.
pub const FLIGHT_COMMIT: &str = env!("FLIGHT_COMMIT");

/// The recording format's version; a reader that does not match refuses.
pub const FLIGHT_FORMAT: u64 = 1;

/// One recording's header, read back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlightHeader {
    pub commit: String,
    pub dirty: bool,
    pub node: u128,
    pub format: u64,
}

/// The reader path's refusal reasons.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FlightReadError {
    Io(String),
    MissingHeader,
    UnknownFormat(u64),
    CommitMismatch { recorded: String, reader: String },
}

impl std::fmt::Display for FlightReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FlightReadError::Io(error) => write!(f, "flight recording read failed: {error}"),
            FlightReadError::MissingHeader => {
                write!(f, "flight recording opens on no flight-header line")
            }
            FlightReadError::UnknownFormat(version) => {
                write!(
                    f,
                    "flight recording format {version} is unknown to this reader"
                )
            }
            FlightReadError::CommitMismatch { recorded, reader } => write!(
                f,
                "flight recording was recorded by commit {recorded}; this reader is \
                 commit {reader} — a recording is readable ONLY by the code as-at \
                 its commit (check out {recorded} to read it)"
            ),
        }
    }
}

impl std::error::Error for FlightReadError {}

/// Reads the recording's header: its FIRST line. `MissingHeader` when the
/// first line is not a `flight-header` (an empty or mangled file).
pub fn read_header(path: &Path) -> Result<FlightHeader, FlightReadError> {
    read_header_on(&*std_disk(), path)
}

/// [`read_header`] against a named disk.
pub fn read_header_on(disk: &dyn Disk, path: &Path) -> Result<FlightHeader, FlightReadError> {
    let text = disk
        .read_to_string(path)
        .map_err(|error| FlightReadError::Io(error.to_string()))?;
    let first = text.lines().next().ok_or(FlightReadError::MissingHeader)?;
    let value: Value = serde_json::from_str(first).map_err(|_| FlightReadError::MissingHeader)?;
    if value.get("kind").and_then(|kind| kind.as_str()) != Some("flight-header") {
        return Err(FlightReadError::MissingHeader);
    }
    let unknown = FlightReadError::UnknownFormat(value["format"].as_u64().unwrap_or(0));
    let format = value["format"].as_u64().ok_or(unknown)?;
    if format != FLIGHT_FORMAT {
        return Err(FlightReadError::UnknownFormat(format));
    }
    Ok(FlightHeader {
        commit: value["commit"]
            .as_str()
            .ok_or(FlightReadError::MissingHeader)?
            .to_string(),
        dirty: value["dirty"].as_bool().unwrap_or(false),
        node: value["node"]
            .as_number()
            .and_then(serde_json::Number::as_u128)
            .unwrap_or(0),
        format,
    })
}

/// The commit gate: a recording is readable ONLY by code as-at its
/// commit. `Ok` names the recorded commit; `Err(CommitMismatch)` refuses.
pub fn check_commit(header: &FlightHeader, reader_commit: &str) -> Result<String, FlightReadError> {
    if header.commit != reader_commit {
        return Err(FlightReadError::CommitMismatch {
            recorded: header.commit.clone(),
            reader: reader_commit.to_string(),
        });
    }
    Ok(header.commit.clone())
}

/// The reader path's commit facts for THIS build: what a caller passes to
/// [`check_commit`] as the reader's own commit.
pub fn reader_commit() -> &'static str {
    FLIGHT_COMMIT
}
