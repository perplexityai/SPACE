//! What the helper process does around the three steps that read and write
//! layer files, and what its starter reads back. See "The helper process" in
//! `README.md`.

use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use pplx_space_disk_pieces::PieceList;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use crate::job::{is_digest, merged_file_name, merged_temporary_name, remove_if_there};
use crate::pick::{MAX_LAYERS, gains_enough};
use crate::ports::{BuildOutcome, BuildRequest, LeastGain, SourceLayer};

/// The subcommand that runs a program as the helper.
pub const HELPER_SUBCOMMAND: &str = "merge-layers";
/// The merged file is in place under its name.
pub const EXIT_BUILT: i32 = 0;
/// The try failed; it may be made again.
pub const EXIT_FAILED: i32 = 1;
/// The request cannot be taken.
pub const EXIT_BAD_REQUEST: i32 = 2;
/// The built file differs from the run.
pub const EXIT_MISMATCH: i32 = 10;
/// The merged layer would gain less than was asked.
pub const EXIT_LOW_GAIN: i32 = 11;
/// The run can never be merged.
pub const EXIT_UNMERGEABLE: i32 = 12;
/// The disk has no room for the merged file.
pub const EXIT_NO_ROOM: i32 = 13;

/// What [`LayerFiles::build_held`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldBuild {
    Built,
    /// The space could not be held, and nothing was written.
    NoRoom,
}

const VERSION: u64 = 1;
const REQUEST_LIMIT: u64 = 4 * 1024 * 1024;
const ANSWER_LIMIT: usize = 64 * 1024;
const REASON_LIMIT: usize = 512;
const NAME_LIMIT: usize = 255;

/// A record of the index of a layer file.
const RECORD_BYTES: u64 = 16;
/// The header, the trailer and the padding of a merged file, and more.
const FILE_FRAME_BYTES: u64 = 64 << 10;

/// The most that the merged file of `run` can take.
///
/// A build writes one file. Its data is taken from the layers of the run, each
/// sector once at most, so it is no more than their data. A newer record can
/// cut an older one in two, so its index has fewer than twice their records:
/// their sizes, which hold one index of each, and one index more. A layer of
/// unknown mappings counts its whole size for that.
pub fn output_bound(run: &[SourceLayer]) -> u64 {
    run.iter().fold(FILE_FRAME_BYTES, |sum, layer| {
        let index = layer
            .mappings
            .map_or(layer.size, |mappings| mappings.saturating_mul(RECORD_BYTES));
        sum.saturating_add(layer.size).saturating_add(index)
    })
}

/// Why a request could not be read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HelperError {
    /// The input is not a request that the helper takes. The reason names the
    /// field.
    #[error("bad request: {reason}")]
    BadRequest { reason: String },
    /// The input could not be read.
    #[error("cannot read the request: {reason}")]
    Read { reason: String },
}

/// The ids that a merged layer is written with.
#[derive(Debug, Clone, Copy)]
pub struct MergedIds<'a> {
    pub merged: Uuid,
    /// The layer under the run, if there is one.
    pub under: Option<Uuid>,
    /// See [`BuildRequest::under_stands_for`].
    pub under_stands_for: &'a [Uuid],
    /// See [`BuildRequest::stands_for`].
    pub stands_for: &'a [Uuid],
}

impl<'a> MergedIds<'a> {
    pub fn of(request: &'a BuildRequest) -> Self {
        Self {
            merged: request.merged,
            under: request.under,
            under_stands_for: &request.under_stands_for,
            stands_for: &request.stands_for,
        }
    }
}

/// The steps of the helper that read and write layer files. The calls block:
/// the helper is its own process. An `Err` is a reason for a person to read.
pub trait LayerFiles {
    /// An open layer of the run.
    type Source;
    /// Opens one layer of the run: the node's own file in `directory` if the
    /// layer names one and it is there, else a file fetched from the store.
    /// Either way the helper checks its bytes against the layer's digest.
    fn open(&self, directory: &Path, layer: &SourceLayer) -> Result<Self::Source, String>;
    /// SHA-256 of the whole layer file, 64 lower-case hex characters.
    fn digest(&self, source: &Self::Source) -> Result<String, String>;
    /// SHA-256 of the layer file's piece list, which a record may name the
    /// layer by instead. `None` when these files have no such name.
    fn list_sha256(&self, _source: &Self::Source) -> Result<Option<String>, String> {
        Ok(None)
    }
    /// [`Self::list_sha256`] of the piece list of format 1, which an older
    /// record may name the layer by.
    fn old_list_sha256(&self, _source: &Self::Source) -> Result<Option<String>, String> {
        Ok(None)
    }
    /// The bytes of the disk that the layer is a layer of. With `None` the
    /// run is not checked for it before the build.
    fn virtual_size(&self, _source: &Self::Source) -> Result<Option<u64>, String> {
        Ok(None)
    }
    /// How many mappings the merged layer would have. Writes nothing.
    fn plan(&self, run: &[Self::Source]) -> Result<u64, String>;
    /// Writes the merged layer to `target`, a path that does not exist.
    fn build(
        &self,
        run: &[Self::Source],
        target: &Path,
        named: &MergedIds<'_>,
    ) -> Result<(), String>;
    /// [`Self::build`] with `hold` bytes of the disk held for `target` while
    /// it writes. This one holds nothing.
    fn build_held(
        &self,
        run: &[Self::Source],
        target: &Path,
        named: &MergedIds<'_>,
        _hold: u64,
    ) -> Result<HeldBuild, String> {
        self.build(run, target, named).map(|()| HeldBuild::Built)
    }
    /// Puts the built file on the disk before it is compared: this one syncs
    /// it and asks the kernel to drop its cached pages.
    fn settle(&self, target: &Path) -> Result<(), String> {
        sync_and_drop_cache(target).map_err(|error| error.to_string())
    }
    /// Whether the file at `target` reads the same as the run, range by range.
    fn equals_run(&self, run: &[Self::Source], target: &Path) -> Result<bool, String>;
    /// Called before the helper itself reads `bytes` of the merged file, so
    /// that a cap on reads covers these too. By default it does not wait.
    fn pace_read(&self, _bytes: usize) {}
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireRequest {
    version: u64,
    directory: PathBuf,
    run: Vec<WireLayer>,
    merged: Uuid,
    file: String,
    under: Option<Uuid>,
    under_stands_for: Vec<Uuid>,
    stands_for: Vec<Uuid>,
    least_gain: Option<WireGain>,
    /// Left out when off, so that such a request reads as it did before.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    name_by_piece_list: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireLayer {
    id: Uuid,
    size: u64,
    mappings: Option<u64>,
    digest: Option<String>,
    file: Option<String>,
    key: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireGain {
    run_mappings: u64,
    per_cent: u8,
}

/// Read before the rest, as a later version may have other fields.
#[derive(Deserialize)]
struct Versioned {
    version: u64,
}

/// Writes `request` as the helper reads it.
///
/// # Errors
///
/// When `out` cannot be written, the directory's path is not UTF-8, or the
/// request is longer than [`read_request`] takes.
pub fn write_request(request: &BuildRequest, out: &mut impl io::Write) -> io::Result<()> {
    let wire = WireRequest {
        version: VERSION,
        directory: request.directory.clone(),
        run: request
            .run
            .iter()
            .map(|layer| WireLayer {
                id: layer.id,
                size: layer.size,
                mappings: layer.mappings,
                digest: layer.digest.clone(),
                file: layer.file.clone(),
                key: layer.key.clone(),
            })
            .collect(),
        merged: request.merged,
        file: request.file.clone(),
        under: request.under,
        under_stands_for: request.under_stands_for.clone(),
        stands_for: request.stands_for.clone(),
        least_gain: request.least_gain.map(|gain| WireGain {
            run_mappings: gain.run_mappings,
            per_cent: gain.per_cent,
        }),
        name_by_piece_list: request.name_by_piece_list,
    };
    let bytes = serde_json::to_vec(&wire)?;
    if bytes.len() as u64 > REQUEST_LIMIT {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the request is longer than 4 MiB",
        ));
    }
    out.write_all(&bytes)?;
    out.flush()
}

/// Reads one request, as [`write_request`] wrote it, to the end of `input`.
///
/// Among the rules: `file` is [`merged_file_name`] of the merged id, and no
/// two layers of the run name the same `file` or the same `key`.
///
/// # Errors
///
/// [`HelperError::Read`] when `input` cannot be read, and
/// [`HelperError::BadRequest`] for input of more than 4 MiB, of another
/// version or with an unknown field, and for a request that breaks a rule of
/// "The helper process" in `README.md`.
pub fn read_request(input: &mut impl io::Read) -> Result<BuildRequest, HelperError> {
    let mut bytes = Vec::new();
    input
        .take(REQUEST_LIMIT + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| HelperError::Read {
            reason: error.to_string(),
        })?;
    let bad = |reason: String| HelperError::BadRequest { reason };
    if bytes.len() as u64 > REQUEST_LIMIT {
        return Err(bad("the input is longer than 4 MiB".to_owned()));
    }
    let Versioned { version } =
        serde_json::from_slice(&bytes).map_err(|error| bad(error.to_string()))?;
    if version != VERSION {
        return Err(bad(format!("version: {version} is not {VERSION}")));
    }
    let wire: WireRequest =
        serde_json::from_slice(&bytes).map_err(|error| bad(error.to_string()))?;
    let request = BuildRequest {
        directory: wire.directory,
        run: wire
            .run
            .into_iter()
            .map(|layer| SourceLayer {
                id: layer.id,
                size: layer.size,
                mappings: layer.mappings,
                digest: layer.digest,
                file: layer.file,
                key: layer.key,
            })
            .collect(),
        merged: wire.merged,
        file: wire.file,
        under: wire.under,
        name_by_piece_list: wire.name_by_piece_list,
        under_stands_for: wire.under_stands_for,
        stands_for: wire.stands_for,
        least_gain: wire.least_gain.map(|gain| LeastGain {
            run_mappings: gain.run_mappings,
            per_cent: gain.per_cent,
        }),
    };
    check(&request).map_err(bad)?;
    Ok(request)
}

pub(crate) fn is_plain_name(name: &str) -> bool {
    !matches!(name, "" | "." | "..")
        && name.len() <= NAME_LIMIT
        && !name.contains(['/', '\\', '\0'])
}

/// The rules that a request keeps, apart from the form on the wire.
fn check(request: &BuildRequest) -> Result<(), String> {
    let layers = request.run.len();
    if !(2..MAX_LAYERS).contains(&layers) {
        return Err(format!(
            "run: {layers} layers, not from 2 to {}",
            MAX_LAYERS - 1
        ));
    }
    let mut ids = HashSet::new();
    if let Some(layer) = request.run.iter().find(|layer| !ids.insert(layer.id)) {
        return Err(format!("run: the id {} is there twice", layer.id));
    }
    if ids.contains(&request.merged) {
        return Err("merged: the id is in the run".to_owned());
    }
    if let Some(under) = request.under {
        if under == request.merged {
            return Err("merged: the id is that of the layer under the run".to_owned());
        }
        if ids.contains(&under) {
            return Err("under: the id is in the run".to_owned());
        }
    }
    // The rename and the remove go to this name, so it can be no other file.
    if request.file != merged_file_name(request.merged) {
        return Err("file: not the name of the merged layer".to_owned());
    }
    let temporary = merged_temporary_name(&request.file);
    // Two layers that read one file give a wrong merged layer, and the compare
    // cannot find it, as it reads the same sources.
    let mut files = HashSet::new();
    let mut keys = HashSet::new();
    for layer in &request.run {
        let id = layer.id;
        if let Some(file) = &layer.file {
            if !is_plain_name(file) {
                return Err(format!("run.file: layer {id}: not a plain name"));
            }
            // The helper removes and replaces these two names.
            if *file == request.file || *file == temporary {
                return Err(format!(
                    "run.file: layer {id}: a name that the merged file takes"
                ));
            }
            if !files.insert(file) {
                return Err(format!(
                    "run.file: layer {id}: the file of an earlier layer"
                ));
            }
        } else if layer.key.is_none() {
            return Err(format!("run: layer {id} has neither file nor key"));
        }
        if let Some(key) = &layer.key
            && !keys.insert(key)
        {
            return Err(format!("run.key: layer {id}: the key of an earlier layer"));
        }
        if layer.digest.as_deref().is_some_and(|d| !is_digest(d)) {
            return Err(format!(
                "run.digest: layer {id}: not 64 lower-case hex characters"
            ));
        }
    }
    // The pick refuses a list with such a sum, so no caller means it.
    let mappings = request
        .run
        .iter()
        .filter_map(|layer| layer.mappings)
        .try_fold(0u64, u64::checked_add)
        .ok_or("run.mappings: the sum is past a u64")?;
    if let Some(gain) = request.least_gain {
        if !(1..=100).contains(&gain.per_cent) {
            return Err("least_gain.per_cent: not from 1 to 100".to_owned());
        }
        if request.run.iter().any(|layer| layer.mappings.is_none()) {
            return Err("least_gain: a layer of the run has unknown mappings".to_owned());
        }
        // The gain is measured against it, so it has to be that of this run.
        if gain.run_mappings != mappings {
            return Err("least_gain.run_mappings: not the sum of the run's mappings".to_owned());
        }
    }
    Ok(())
}

/// The one line that the helper answers.
#[derive(Serialize, Deserialize)]
struct Answer {
    version: u64,
    #[serde(flatten)]
    outcome: Outcome,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
enum Outcome {
    Built { size: u64, digest: String },
    Mismatch,
    LowGain { mappings: u64 },
    Unmergeable { reason: String },
    NoRoom { reason: String },
    Failed { reason: String },
}

impl Outcome {
    fn exit_code(&self) -> i32 {
        match self {
            Self::Built { .. } => EXIT_BUILT,
            Self::Mismatch => EXIT_MISMATCH,
            Self::LowGain { .. } => EXIT_LOW_GAIN,
            Self::Unmergeable { .. } => EXIT_UNMERGEABLE,
            Self::NoRoom { .. } => EXIT_NO_ROOM,
            Self::Failed { .. } => EXIT_FAILED,
        }
    }
}

/// `reason` as one line of at most 512 bytes.
fn short(reason: &str) -> String {
    let mut short = String::new();
    for c in reason.chars() {
        let c = if c.is_control() { ' ' } else { c };
        if short.len() + c.len_utf8() > REASON_LIMIT {
            break;
        }
        short.push(c);
    }
    short
}

/// Does the work of one request and writes the answer, one line of JSON, to
/// `answer`. The result is the exit code of the process: one of the `EXIT_`
/// constants. A call may be made again after any stop of the process.
pub fn run_helper<L: LayerFiles>(
    request: &BuildRequest,
    layers: &L,
    answer: &mut impl io::Write,
) -> i32 {
    let checked = check(request).and_then(|()| {
        if request.directory.is_dir() {
            Ok(())
        } else {
            Err("directory: not an existing directory".to_owned())
        }
    });
    let (outcome, code) = match checked {
        Err(reason) => (Outcome::Failed { reason }, EXIT_BAD_REQUEST),
        Ok(()) => {
            let outcome =
                merge(request, layers).unwrap_or_else(|reason| Outcome::Failed { reason });
            let code = outcome.exit_code();
            (outcome, code)
        }
    };
    match write_answer(outcome, answer) {
        Ok(()) => code,
        Err(_) => EXIT_FAILED,
    }
}

fn write_answer(mut outcome: Outcome, answer: &mut impl io::Write) -> io::Result<()> {
    if let Outcome::Failed { reason }
    | Outcome::Unmergeable { reason }
    | Outcome::NoRoom { reason } = &mut outcome
    {
        *reason = short(reason);
    }
    let mut line = serde_json::to_vec(&Answer {
        version: VERSION,
        outcome,
    })?;
    line.push(b'\n');
    answer.write_all(&line)?;
    answer.flush()
}

/// Removes a file that must not stay. A failure changes no answer: the next
/// try and the drop of the job remove the file again.
fn discard_file(path: &Path) {
    let _ = remove_if_there(path);
}

fn merge<L: LayerFiles>(request: &BuildRequest, layers: &L) -> Result<Outcome, String> {
    let directory = &request.directory;
    let target = directory.join(&request.file);
    let temporary = directory.join(merged_temporary_name(&request.file));
    remove_if_there(&temporary)
        .map_err(|error| format!("cannot remove the temporary file: {error}"))?;

    let mut run = Vec::with_capacity(request.run.len());
    for layer in &request.run {
        let id = layer.id;
        let source = layers
            .open(directory, layer)
            .map_err(|reason| format!("cannot open layer {id}: {reason}"))?;
        // A file of the node is checked as a fetched one is: the compare reads
        // the same bytes as the build, so a damaged source would pass it.
        let expected = layer
            .digest
            .as_ref()
            .ok_or_else(|| format!("layer {id} has no digest to check it"))?;
        let found = layers
            .digest(&source)
            .map_err(|reason| format!("cannot hash layer {id}: {reason}"))?;
        // The list is hashed only for a layer that the whole file does not name.
        if found != *expected {
            let list = layers
                .list_sha256(&source)
                .map_err(|reason| format!("cannot hash layer {id}: {reason}"))?;
            if list.as_ref() != Some(expected)
                && layers
                    .old_list_sha256(&source)
                    .map_err(|reason| format!("cannot hash layer {id}: {reason}"))?
                    .as_ref()
                    != Some(expected)
            {
                return Err(format!("layer {id} has another digest"));
            }
        }
        run.push(source);
    }

    if let Some(reason) = never_mergeable(layers, &run)? {
        discard_file(&target);
        return Ok(Outcome::Unmergeable { reason });
    }

    if let Some(gain) = request.least_gain {
        let mappings = layers
            .plan(&run)
            .map_err(|reason| format!("cannot plan the merge: {reason}"))?;
        if !gains_enough(gain.run_mappings, mappings, gain.per_cent) {
            discard_file(&target);
            return Ok(Outcome::LowGain { mappings });
        }
    }

    let result = write_merged(request, layers, &run, &temporary, &target);
    if result.is_err() {
        discard_file(&temporary);
    }
    result
}

/// Why no merge of these layers can ever be right, if so.
fn never_mergeable<L: LayerFiles>(layers: &L, run: &[L::Source]) -> Result<Option<String>, String> {
    let mut first = None;
    for source in run {
        let size = layers
            .virtual_size(source)
            .map_err(|reason| format!("cannot read a virtual size: {reason}"))?;
        let Some(size) = size else {
            continue;
        };
        if size == 0 {
            return Ok(Some("a layer has a virtual size of 0".to_owned()));
        }
        if size != *first.get_or_insert(size) {
            return Ok(Some("the layers have different virtual sizes".to_owned()));
        }
    }
    Ok(None)
}

/// Builds under the temporary name, compares, and renames into place. The
/// caller removes the temporary file after an `Err`.
fn write_merged<L: LayerFiles>(
    request: &BuildRequest,
    layers: &L,
    run: &[L::Source],
    temporary: &Path,
    target: &Path,
) -> Result<Outcome, String> {
    let bound = output_bound(&request.run);
    let held = layers
        .build_held(run, temporary, &MergedIds::of(request), bound)
        .map_err(|reason| format!("cannot build the merged file: {reason}"))?;
    if held == HeldBuild::NoRoom {
        discard_file(temporary);
        let reason = format!("the disk cannot hold {bound} bytes for the merged file");
        return Ok(Outcome::NoRoom { reason });
    }
    layers
        .settle(temporary)
        .map_err(|reason| format!("cannot sync the merged file: {reason}"))?;
    let equal = layers
        .equals_run(run, temporary)
        .map_err(|reason| format!("cannot compare the merged file: {reason}"))?;
    if !equal {
        discard_file(temporary);
        discard_file(target);
        return Ok(Outcome::Mismatch);
    }
    let (size, digest) = size_and_hash(temporary, |bytes| layers.pace_read(bytes))
        .map_err(|error| format!("cannot read the merged file back: {error}"))?;
    let digest = if request.name_by_piece_list {
        list_root(temporary, |bytes| layers.pace_read(bytes))
            .map_err(|error| format!("cannot list the pieces of the merged file: {error}"))?
    } else {
        digest
    };
    fs::rename(temporary, target)
        .and_then(|()| File::open(&request.directory)?.sync_all())
        .map_err(|error| format!("cannot put the merged file in place: {error}"))?;
    Ok(Outcome::Built { size, digest })
}

/// The SHA-256 of the piece list of the file, in lower-case hex.
fn list_root(path: &Path, pace: impl Fn(usize)) -> io::Result<String> {
    let file = Paced {
        file: File::open(path)?,
        pace,
    };
    Ok(hex::encode(PieceList::read_layer(file)?.root()))
}

/// A file of which each read waits for `pace` first.
struct Paced<P> {
    file: File,
    pace: P,
}

impl<P: Fn(usize)> Read for Paced<P> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        (self.pace)(buffer.len());
        self.file.read(buffer)
    }
}

/// Syncs the file, then asks the kernel to drop its cached pages, so that a
/// compare after this reads from the disk where the kernel agrees. The request
/// is advice: it does not prove that a later read comes from the disk, and it
/// says nothing about a loss of power. Not on Linux, it only syncs.
pub(crate) fn sync_and_drop_cache(path: &Path) -> io::Result<()> {
    let file = File::open(path)?;
    file.sync_all()?;
    #[cfg(target_os = "linux")]
    nix::fcntl::posix_fadvise(
        &file,
        0,
        0,
        nix::fcntl::PosixFadviseAdvice::POSIX_FADV_DONTNEED,
    )?;
    Ok(())
}

/// Reads the file once for its size and SHA-256.
fn size_and_hash(path: &Path, pace: impl Fn(usize)) -> io::Result<(u64, String)> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0; 64 * 1024];
    let mut size = 0_u64;
    loop {
        pace(buffer.len());
        let read = match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        hasher.update(buffer.get(..read).unwrap_or_default());
        size += read as u64;
    }
    if size != file.metadata()?.len() {
        return Err(io::Error::other("the size changed while it was read"));
    }
    Ok((size, hex::encode(hasher.finalize())))
}

/// What the starter of the helper makes of its exit code and of what it wrote.
/// `exit_code` is `None` for a process that was killed. Only a code and a last
/// line that say the same give [`BuildOutcome::Built`],
/// [`BuildOutcome::Mismatch`], [`BuildOutcome::LowGain`],
/// [`BuildOutcome::Unmergeable`] or [`BuildOutcome::NoRoom`]; all else is
/// [`BuildOutcome::Failed`].
pub fn build_outcome(exit_code: Option<i32>, answer: &[u8]) -> BuildOutcome {
    let said = Some(answer)
        .filter(|answer| answer.len() <= ANSWER_LIMIT)
        .and_then(|answer| {
            answer
                .split(|byte| *byte == b'\n')
                .map(<[u8]>::trim_ascii)
                .rfind(|line| !line.is_empty())
        })
        .and_then(|line| serde_json::from_slice::<Answer>(line).ok())
        .filter(|answer| answer.version == VERSION)
        .map(|answer| answer.outcome);
    let reason = match (exit_code, said) {
        (Some(EXIT_BUILT), Some(Outcome::Built { size, digest })) if is_digest(&digest) => {
            return BuildOutcome::Built { size, digest };
        }
        (Some(EXIT_MISMATCH), Some(Outcome::Mismatch)) => return BuildOutcome::Mismatch,
        (Some(EXIT_LOW_GAIN), Some(Outcome::LowGain { mappings })) => {
            return BuildOutcome::LowGain { mappings };
        }
        (Some(EXIT_UNMERGEABLE), Some(Outcome::Unmergeable { reason })) => {
            return BuildOutcome::Unmergeable {
                reason: short(&reason),
            };
        }
        (Some(EXIT_NO_ROOM), Some(Outcome::NoRoom { reason })) => {
            return BuildOutcome::NoRoom {
                reason: short(&reason),
            };
        }
        (_, Some(Outcome::Failed { reason })) => Some(reason),
        _ => None,
    };
    let mut text = match exit_code {
        Some(code) => format!("the helper ended with code {code}"),
        None => "the helper ended with no exit code".to_owned(),
    };
    if let Some(reason) = reason {
        text.push_str(": ");
        text.push_str(&short(&reason));
    }
    BuildOutcome::Failed { reason: text }
}

#[cfg(test)]
mod tests;
