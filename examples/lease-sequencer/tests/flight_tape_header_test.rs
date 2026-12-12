//! The flight-tape header reader, pinned: the example's own parser of the
//! recording header (the first line of a flight recording) must keep its
//! exact verdicts — the flight-header kind gate, the format gate, the
//! commit gate, and the honest reader's mangled-line counting. The
//! advisory-lock crate's flight.rs reads the same header shape; the two
//! readers' agreement is pinned by the gated test at the end of this
//! file (it runs in the flight-recorder build shape).

use std::io::Write;

use lease_sequencer::flight_tape::{self, FLIGHT_FORMAT, FlightError, READER_COMMIT};

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../.tmp/flight-tape-parser")
        .join(format!("{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("the scratch root creates");
    dir
}

fn write_tape(dir: &std::path::Path, lines: &[String]) -> std::path::PathBuf {
    let path = dir.join("flight.tape");
    let mut file = std::fs::File::create(&path).expect("the tape creates");
    for line in lines {
        writeln!(file, "{line}").expect("the line writes");
    }
    path
}

fn header_line() -> String {
    format!(
        "{{\"kind\":\"flight-header\",\"commit\":\"{READER_COMMIT}\",\"dirty\":true,\"node\":7,\"format\":{FLIGHT_FORMAT}}}"
    )
}

#[test]
fn a_valid_header_reads_with_every_field() {
    let path = write_tape(&scratch("valid"), &[header_line()]);
    let header = flight_tape::read_header(&path).expect("the header reads");
    assert_eq!(header.commit, READER_COMMIT);
    assert!(header.dirty, "the dirty flag reads");
    assert_eq!(header.node, 7);
    assert_eq!(header.format, FLIGHT_FORMAT);
    // The commit gate accepts the reader's own commit, naming it back.
    assert_eq!(
        flight_tape::check_commit(&header, READER_COMMIT),
        Ok(READER_COMMIT.to_string())
    );
}

#[test]
fn a_foreign_commit_is_refused_with_both_sides_named() {
    let path = write_tape(
        &scratch("foreign-commit"),
        &[header_line().replace(READER_COMMIT, "0000deadbeef")],
    );
    let header = flight_tape::read_header(&path).expect("the header reads");
    assert_eq!(
        flight_tape::check_commit(&header, READER_COMMIT),
        Err(FlightError::CommitMismatch {
            recorded: "0000deadbeef".to_string(),
            reader: READER_COMMIT.to_string(),
        }),
        "the gate names the recorded and the reader commit"
    );
}

#[test]
fn every_mangled_or_foreign_header_refuses() {
    let dir = scratch("refusals");
    // A first line that is not flight-header JSON.
    let not_json = write_tape(&dir, &["not a header at all".to_string()]);
    assert_eq!(
        flight_tape::read_header(&not_json),
        Err(FlightError::MissingHeader)
    );
    // A valid JSON first line of the wrong kind.
    let wrong_kind = write_tape(
        &dir,
        &["{\"kind\":\"not-a-flight-header\",\"format\":1}".to_string()],
    );
    assert_eq!(
        flight_tape::read_header(&wrong_kind),
        Err(FlightError::MissingHeader)
    );
    // A flight-header of a future format.
    let future_format = write_tape(
        &dir,
        &[format!(
            "{{\"kind\":\"flight-header\",\"commit\":\"{READER_COMMIT}\",\"dirty\":false,\"node\":1,\"format\":{}}}",
            FLIGHT_FORMAT + 1
        )],
    );
    assert_eq!(
        flight_tape::read_header(&future_format),
        Err(FlightError::UnknownFormat(FLIGHT_FORMAT + 1))
    );
    // A header missing the format field reads as UnknownFormat(0) — the
    // ONE reader's verdict, shared with the advisory-lock side (the
    // retired local reader answered MissingHeader here; the unification
    // settles on the canonical refusal).
    let no_format = write_tape(
        &dir,
        &[format!(
            "{{\"kind\":\"flight-header\",\"commit\":\"{READER_COMMIT}\",\"dirty\":false,\"node\":1}}"
        )],
    );
    assert_eq!(
        flight_tape::read_header(&no_format),
        Err(FlightError::UnknownFormat(0))
    );
}

#[test]
fn the_events_reader_skips_and_counts_mangled_lines() {
    let lines = vec![
        header_line(),
        "{\"kind\":\"receive-in\",\"seq\":1,\"ts_ms\":10,\"detail\":{}}".to_string(),
        "mangled garbage".to_string(),
        "{\"seq\":2,\"ts_ms\":11,\"detail\":{}}".to_string(),
        "{\"kind\":\"emit\",\"seq\":3,\"ts_ms\":12,\"detail\":{\"to\":7}}".to_string(),
    ];
    let path = write_tape(&scratch("events"), &lines);
    let (events, mangled) = flight_tape::read_events(&path).expect("the events read");
    // Both the unparseable line AND the kindless JSON line are mangled:
    // the honest reader never guesses a kind, and counts every line it
    // cannot classify. The two fully-shaped events survive.
    assert_eq!(
        mangled, 2,
        "the unparseable and the kindless line both count"
    );
    assert_eq!(events.len(), 2, "the two fully-shaped events survive");
    assert_eq!(events[0].kind, "receive-in");
    assert_eq!(events[0].seq, 1);
    assert_eq!(events[1].kind, "emit");
    assert_eq!(events[1].detail["to"], 7);
}

// The two in-tree readers of the same flight-tape header, pinned to
// agree on a real tape line. The advisory-lock reader only exists in the
// flight-recorder build shape, so this agreement pin rides that feature.
#[cfg(feature = "flight-recorder")]
#[test]
fn both_flight_tape_readers_agree_on_a_real_tape() {
    let path = write_tape(&scratch("agreement"), &[header_line()]);
    let ours = flight_tape::read_header(&path).expect("the example reader parses");
    let theirs =
        lunet_advisory_lock::flight::read_header(&path).expect("the advisory-lock reader parses");
    assert_eq!(ours.commit, theirs.commit);
    assert_eq!(ours.dirty, theirs.dirty);
    assert_eq!(ours.node, theirs.node);
    assert_eq!(ours.format, theirs.format);
}
