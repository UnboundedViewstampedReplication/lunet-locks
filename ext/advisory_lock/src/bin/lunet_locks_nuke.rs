//! The `lunet_locks_nuke` admin tool: print a marker store (corruption
//! labelled) and reset it — a destructive, confirmed operator action.
//! Never panics, including on a corrupt store: every failure is a
//! one-line stderr message with a nonzero exit.

use std::io::Write as _;
use std::path::{Path, PathBuf};

use clap::Parser;

use lunet_advisory_lock::disk::{Disk, std_disk};
use tbio::marker::{self, CopyInfo, MarkerConfig, MarkerState, NodeIdentity};

const PREFIX: &str = "lunet_locks_nuke";
const EXIT_FAILURE: i32 = 1;
const EXIT_USAGE: i32 = 2;
const EXIT_NOINPUT: i32 = 66;

#[derive(Parser)]
#[command(
    name = PREFIX,
    about = "Print everything in a lifecycle marker store (corruption \
              labelled), and optionally reset it — a destructive, \
              confirmed operator action."
)]
struct Args {
    /// The node's state path; the marker file is `<state>.superblock`.
    state: PathBuf,

    /// Reset target state: `unflushed`, `stopped`, or `flushed`.
    #[arg(long)]
    set_state: Option<String>,

    /// Cluster number for a reset; required with every reset field.
    #[arg(long)]
    cluster: Option<u128>,

    /// System identifier for a reset.
    #[arg(long)]
    set_system: Option<u16>,

    /// Opaque 128-bit identity for a reset, as 32 hexadecimal digits.
    #[arg(long)]
    set_identity: Option<String>,

    /// Skip the interactive y/n review (the ONLY override; the flag IS
    /// the consent).
    #[arg(long)]
    dangerously_skip_review: bool,

    /// Suppress informational stdout; errors still go to stderr and the
    /// prompt is NOT suppressed.
    #[arg(short = 'q', long)]
    quiet: bool,
}

fn main() -> std::process::ExitCode {
    let args = Args::parse();
    std::process::ExitCode::from(run(&args) as u8)
}

fn run(args: &Args) -> i32 {
    let disk = std_disk();
    let writing = args.set_state.is_some()
        || args.cluster.is_some()
        || args.set_system.is_some()
        || args.set_identity.is_some();
    let superblock = superblock_path(&args.state);

    if !writing && !disk.exists(&superblock) {
        eprintln!(
            "{PREFIX}: {}: no such file or directory",
            superblock.display()
        );
        return EXIT_NOINPUT;
    }

    let geometry = match marker::geometry() {
        Ok(geometry) => geometry,
        Err(err) => {
            eprintln!("{PREFIX}: the marker zone geometry failed: {err}");
            return EXIT_FAILURE;
        }
    };
    let copies = marker::inspect(&superblock).unwrap_or_default();
    if !args.quiet {
        print_dump(&*disk, &superblock, geometry, &copies);
    }
    if !writing {
        return 0;
    }

    let (Some(cluster), Some(system), Some(identity)) =
        (args.cluster, args.set_system, args.set_identity.as_deref())
    else {
        eprintln!("{PREFIX}: a reset requires --cluster, --set-system and --set-identity together");
        return EXIT_USAGE;
    };
    if system == 0 {
        eprintln!("{PREFIX}: the system identifier must be nonzero");
        return EXIT_USAGE;
    }
    let identity = match parse_identity(identity) {
        Some(identity) => identity,
        None => {
            eprintln!(
                "{PREFIX}: --set-identity must be 32 hexadecimal digits naming a nonzero value"
            );
            return EXIT_USAGE;
        }
    };
    let state = match &args.set_state {
        Some(name) => match resolve_state_name(name) {
            Some(state) => state,
            None => {
                eprintln!(
                    "{PREFIX}: unknown state {name:?}; the lifecycle states are \
                     unflushed | stopped | flushed"
                );
                return EXIT_USAGE;
            }
        },
        None => copies
            .iter()
            .filter(|copy| copy.readable == 1 && copy.valid_checksum == 1)
            .max_by_key(|copy| copy.sequence)
            .and_then(|copy| MarkerState::from_code(copy.state))
            .unwrap_or(MarkerState::Unflushed),
    };

    if !args.quiet {
        println!("reset plan:");
        println!(
            "  superblock copies <- fresh format: cluster={cluster} system={system} \
             identity={} state={} (4x, forced I/O, verified)",
            hex_identity(identity),
            state.name(),
        );
        println!();
    }
    if !args.dangerously_skip_review {
        eprint!("{PREFIX}: proceed with the reset? [y/N] ");
        let _ = std::io::stderr().flush();
        let mut answer = String::new();
        if std::io::stdin().read_line(&mut answer).is_err() || !matches!(answer.trim(), "y" | "Y") {
            eprintln!("{PREFIX}: aborted: not confirmed");
            return 0;
        }
    }

    if let Err(code) = marker::format(
        &superblock,
        MarkerConfig::new(cluster, system),
        identity,
        state,
    ) {
        eprintln!("{PREFIX}: the reset failed (FFI code {code})");
        return EXIT_FAILURE;
    }
    0
}

fn parse_identity(text: &str) -> Option<NodeIdentity> {
    let digits = text.strip_prefix("0x").unwrap_or(text);
    if digits.len() != 32 || !digits.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let mut bytes = [0u8; 16];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&digits[index * 2..index * 2 + 2], 16).ok()?;
    }
    if bytes == [0u8; 16] {
        return None;
    }
    Some(NodeIdentity::new(bytes))
}

fn hex_identity(identity: NodeIdentity) -> String {
    identity
        .to_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn resolve_state_name(name: &str) -> Option<MarkerState> {
    let index = marker::STATE_NAMES.iter().position(|word| *word == name)?;
    MarkerState::from_code(index as u32)
}

fn print_dump(
    disk: &dyn Disk,
    superblock: &Path,
    geometry: marker::Geometry,
    _copies: &[CopyInfo],
) {
    println!("marker state: {}", superblock.display());
    println!();
    match marker::inspect(superblock) {
        Ok(copies) => {
            println!(
                "superblock copies ({} copies, {}-byte zones):",
                geometry.copies, geometry.copy_size
            );
            print_copies(disk, superblock, &copies, geometry);
            println!();
            println!("{}", verdict(&copies));
        }
        Err(_) => {
            println!("superblock copies: the marker store file does not exist");
            println!("verdict: ABSENT (no marker store file)");
        }
    }
    println!();
}

fn print_copies(
    disk: &dyn Disk,
    superblock: &Path,
    copies: &[CopyInfo],
    geometry: marker::Geometry,
) {
    let raw = disk.read(superblock).ok();
    for (slot, copy) in copies.iter().enumerate() {
        if copy.readable == 0 {
            println!("copy {slot}: ABSENT (torn zone; no header bytes)");
            continue;
        }
        if copy.valid_checksum == 0 {
            let hex = raw
                .as_deref()
                .and_then(|bytes| zone_head_hex(bytes, slot, geometry))
                .unwrap_or_else(|| "<unreadable>".to_owned());
            println!("copy {slot}: CORRUPT (BAD CHECKSUM) raw=0x{hex}…");
            continue;
        }
        let state = marker::state_name(copy.state).unwrap_or("INVALID STATE CODE");
        let state_string = raw
            .as_deref()
            .map(|bytes| on_block_state_string(bytes, slot, geometry))
            .unwrap_or_else(|| "<unreadable>".to_owned());
        println!(
            "copy {slot}: checksum=valid sequence={} state={state} state_string=\"{state_string}\" \
             identity={} checksum=0x{:016x}{:016x}",
            copy.sequence,
            hex_identity(
                copy.identity()
                    .expect("a checksum-valid copy carries an identity")
            ),
            copy.checksum_hi,
            copy.checksum_lo,
        );
    }
}

fn verdict(copies: &[CopyInfo]) -> String {
    let corrupt: Vec<usize> = copies
        .iter()
        .enumerate()
        .filter(|(_, copy)| copy.readable == 1 && copy.valid_checksum == 0)
        .map(|(slot, _)| slot)
        .collect();
    if !corrupt.is_empty() {
        let named = corrupt
            .iter()
            .map(|slot| format!("copy {slot}"))
            .collect::<Vec<_>>()
            .join(", ");
        let plural = if corrupt.len() == 1 { "" } else { "s" };
        return format!("verdict: CORRUPT ({named}: bad checksum{plural})");
    }
    let readable: Vec<&CopyInfo> = copies.iter().filter(|copy| copy.readable == 1).collect();
    if readable.is_empty() {
        return "verdict: ABSENT (no readable copy)".to_owned();
    }
    let unanimous = readable.len() == copies.len()
        && readable.windows(2).all(|pair| {
            pair[0].sequence == pair[1].sequence
                && pair[0].state == pair[1].state
                && pair[0].identity() == pair[1].identity()
        });
    if unanimous {
        "verdict: OK".to_owned()
    } else {
        "verdict: TORN (working copies disagree)".to_owned()
    }
}

fn zone_head_hex(bytes: &[u8], slot: usize, geometry: marker::Geometry) -> Option<String> {
    let start = geometry.copy_size.checked_mul(slot)?;
    let head = bytes.get(start..)?.iter().take(16);
    let mut hex = String::with_capacity(16 * 2);
    for byte in head {
        use std::fmt::Write as _;
        let _ = write!(hex, "{byte:02x}");
    }
    Some(hex)
}

fn on_block_state_string(bytes: &[u8], slot: usize, geometry: marker::Geometry) -> String {
    let start = match geometry
        .copy_size
        .checked_mul(slot)
        .and_then(|zone| zone.checked_add(marker::state_string_offset()))
    {
        Some(start) => start,
        None => return "<unreadable>".to_owned(),
    };
    let end = start + marker::STATE_STRING_LEN;
    match bytes.get(start..end) {
        Some(zone) => String::from_utf8_lossy(zone).trim_end().to_owned(),
        None => "<unreadable>".to_owned(),
    }
}

/// The superblock path, shared with the marker store itself. Windows has
/// no store-side superblock (its backend keeps the single-file record),
/// so the tool carries its own append there.
#[cfg(not(target_os = "windows"))]
use lunet_advisory_lock::superblock_path;

#[cfg(target_os = "windows")]
fn superblock_path(state: &Path) -> PathBuf {
    let mut os = state.as_os_str().to_os_string();
    os.push(".superblock");
    PathBuf::from(os)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reset_identity_parses_exactly_128_bits() {
        let identity = parse_identity("00112233445566778899aabbccddeeff").expect("valid identity");
        assert_eq!(
            identity.to_bytes(),
            [
                0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
                0xee, 0xff
            ]
        );
        assert!(parse_identity("0x00112233445566778899aabbccddeeff").is_some());
        assert!(parse_identity("00112233445566778899aabbccddee").is_none());
        assert!(parse_identity("00112233445566778899aabbccddeefg").is_none());
        assert!(parse_identity("00000000000000000000000000000000").is_none());
    }

    // The superblock path is a suffix append (never a replace): it must
    // agree byte-for-byte with the marker store's own derivation, which
    // every boot's census and every reset depends on.
    #[test]
    fn the_superblock_path_appends_the_suffix_verbatim() {
        assert_eq!(
            superblock_path(Path::new("node.nonce")),
            PathBuf::from("node.nonce.superblock")
        );
        // A state path that already carries extensions keeps them.
        assert_eq!(
            superblock_path(Path::new("dir/node.nonce")),
            PathBuf::from("dir/node.nonce.superblock")
        );
    }
}
