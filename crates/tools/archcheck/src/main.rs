//! `archcheck`: check repository structure rules declared in `ARCHITECTURE.toml`.
//!
//! Exit status: 0 when no required-mode finding exists, 1 when one does, and 2
//! for configuration, usage or I/O errors.

use std::{
    env,
    ffi::OsString,
    fmt,
    io::{self, Write},
    path::PathBuf,
    process::ExitCode,
};

use pplx_space_archcheck::{
    BASELINE_FILE, Baseline, Context, LoadError, Renames, WriteBaselineError, check,
    config::BaseArchitecture,
    context::find_workspace_root,
    external_sources,
    report::{Format, UnknownFormatError, render, summary},
    skipped, write_baseline, write_baseline_table,
};
use thiserror::Error;

const USAGE: &str = "\
usage: archcheck [--root <path>] [--format human|rdjson]
                 [--base-baseline <path> [--renames <path>]]
                 [--base-architecture <path>]
       archcheck [--root <path>] --write-baseline[=<table>]
       archcheck [--root <path>] --write-external-sources

  --root <path>       repository root (default: the Cargo workspace containing
                      the current directory)
  --format <format>   human (default), or rdjson for reviewdog, with the
                      summary on stderr
  --base-baseline <path>
                      the base branch's architecture-baseline.toml, which the
                      no_new_entries and no_raised_caps behaviours (skipped
                      without it) and crate_names.no_new (limited to the
                      crates listed when it was added without it) compare
                      with
  --renames <path>    the output of git diff -z --name-status --find-renames
                      <base> HEAD: an entry for a file renamed from one the
                      base baseline lists is compared with that entry, not
                      counted as new (without it, it is)
  --base-architecture <path>
                      the base branch's ARCHITECTURE.toml, which
                      crate_names.policy_changed, layers.policy_changed and
                      layers.placement's new or changed unmoved entries
                      compare with (skipped without it), and which decides
                      whether pattern_ratchet seeds an instance's table
                      (without it, a base baseline without the table counts
                      as a new instance)
  --write-external-sources
                      write the list of [rules.external_sources] from the
                      tree, for a person to review
  --write-baseline[=<table>]
                      update or remove the entries of architecture-baseline.toml
                      to match the current tree, or with =<table>
                      (crate_names, pattern_ratchet.<instance> or
                      layers.<check>) only that
                      table's, keeping the others. It lists each violation
                      without an entry, with the entries to paste in the
                      pull request that adds their instance to
                      ARCHITECTURE.toml, and never adds one";

const EXIT_REQUIRED_FINDINGS: u8 = 1;
const EXIT_ERROR: u8 = 2;

/// A command line that cannot be run; printed with the usage text.
#[derive(Debug, Error)]
enum UsageError {
    #[error("argument {0:?} is not valid UTF-8")]
    NonUtf8Argument(OsString),
    #[error("{0} needs a value")]
    MissingValue(String),
    #[error("unexpected argument {0:?}")]
    UnexpectedArgument(String),
    #[error("unexpected argument {0:?}; name a table as --write-baseline={0}")]
    WriteBaselineTable(String),
    #[error("{0} cannot be combined with --write-baseline")]
    BaseWithWriteBaseline(&'static str),
    #[error("--renames needs --base-baseline, whose entries it pairs renamed files with")]
    RenamesWithoutBase,
    #[error(transparent)]
    Format(#[from] UnknownFormatError),
}

#[derive(Debug, Error)]
enum RunError {
    #[error("could not read the current directory: {0}")]
    CurrentDir(#[source] io::Error),
    #[error(transparent)]
    Load(#[from] LoadError),
    #[error(transparent)]
    WriteBaseline(#[from] WriteBaselineError),
    #[error("could not list the entries not added: {0}")]
    NotAddedEntries(#[from] toml::ser::Error),
    #[error("could not write the output: {0}")]
    Output(#[source] io::Error),
}

struct Options {
    root: Option<PathBuf>,
    format: Format,
    base_baseline: Option<PathBuf>,
    renames: Option<PathBuf>,
    base_architecture: Option<PathBuf>,
    write_baseline: Option<WriteBaseline>,
    write_external_sources: bool,
}

/// `--write-baseline`, of every table or of the one named.
enum WriteBaseline {
    All,
    Table(String),
}

fn main() -> ExitCode {
    let result = match parse_args(env::args_os().skip(1)) {
        Ok(Some(options)) => run(options),
        Ok(None) => write(io::stdout(), format_args!("{USAGE}\n")).map(|()| ExitCode::SUCCESS),
        Err(err) => {
            report_error(format_args!("archcheck: {err}\n{USAGE}"));
            return ExitCode::from(EXIT_ERROR);
        }
    };
    match result {
        Ok(code) => code,
        Err(err) => {
            report_error(format_args!("archcheck: error: {err}"));
            ExitCode::from(EXIT_ERROR)
        }
    }
}

fn run(options: Options) -> Result<ExitCode, RunError> {
    let root = match options.root {
        Some(root) => root,
        None => find_workspace_root(&env::current_dir().map_err(RunError::CurrentDir)?)?,
    };

    if options.write_external_sources {
        let ctx = Context::load(&root)?;
        let written = match &ctx.config.rules.external_sources {
            Some(config) => external_sources::write(&root, config)?,
            None => None,
        };
        let line = match written {
            Some(count) => format!("archcheck: wrote {count} external sources"),
            None => "archcheck: external_sources is not configured, or the tree has no \
                     MODULE.bazel; wrote nothing"
                .to_owned(),
        };
        write(io::stdout(), format_args!("{line}\n"))?;
        return Ok(ExitCode::SUCCESS);
    }

    if let Some(scope) = options.write_baseline {
        let (written, tables, kept) = match scope {
            WriteBaseline::All => {
                let written = write_baseline(&root)?;
                let tables = written.baseline.table_names();
                (written, tables, "")
            }
            WriteBaseline::Table(table) => (
                write_baseline_table(&root, &table)?,
                vec![table],
                "; other tables kept",
            ),
        };
        let not_added: String = written
            .not_added
            .iter()
            .map(|line| format!("{line}\n"))
            .collect();
        let path = root.join(BASELINE_FILE);
        let counts: Vec<String> = tables
            .iter()
            .filter_map(|table| {
                let entries = written.baseline.table_len(table)?;
                Some(format!("{entries} {table}"))
            })
            .collect();
        let wrote = match tables.as_slice() {
            [table] if counts.is_empty() => format!(
                "archcheck: {} has no [{table}] table, which only a hand edit adds; left it alone",
                path.display()
            ),
            _ => format!(
                "archcheck: wrote {} entries to {}{kept}",
                counts.join(", "),
                path.display()
            ),
        };
        // Pasted inside its table, an entry belongs only in the pull request
        // that adds its instance to ARCHITECTURE.toml, or moves a listed
        // file's entry with a rename git detects; anywhere else,
        // no_new_entries fails it.
        let entries = if written.not_added_entries.is_empty() {
            String::new()
        } else {
            format!(
                "archcheck: the entries not added, for the pull request that adds their instance \
                 to ARCHITECTURE.toml or for a file git detects as renamed from a listed one \
                 (anywhere else, no_new_entries fails them):\n{}",
                written.not_added_toml()?
            )
        };
        write(io::stdout(), format_args!("{not_added}{wrote}\n{entries}"))?;
        return Ok(ExitCode::SUCCESS);
    }

    let mut ctx = Context::load(&root)?;
    if let Some(path) = &options.base_baseline {
        ctx.base_baseline = Baseline::load_base(path)?;
    }
    if let Some(path) = &options.renames {
        ctx.renames = Some(Renames::load(path)?);
    }
    if let Some(path) = &options.base_architecture {
        ctx.base_architecture = BaseArchitecture::load(path)?;
    }
    let mut findings = check(&ctx);
    let mut external_skipped = None;
    if let Some(config) = &ctx.config.rules.external_sources {
        match external_sources::check(&root, config)? {
            Some(found) => findings.extend(found),
            None => external_skipped = Some("external_sources skipped (no MODULE.bazel)"),
        }
    }
    let report = render(options.format, &findings, ctx.files.len());
    // A line per skip, or warning about a skip, after the summary line.
    let skipped: String = skipped(&ctx)
        .iter()
        .map(String::as_str)
        .chain(external_skipped)
        .map(|line| format!("archcheck: {line}\n"))
        .collect();
    if options.format == Format::Rdjson {
        // stdout holds only the document.
        write(io::stdout(), format_args!("{report}"))?;
        let summary = summary(&findings, ctx.files.len());
        write(io::stderr(), format_args!("{summary}\n{skipped}"))?;
    } else {
        write(io::stdout(), format_args!("{report}{skipped}"))?;
    }
    if findings.iter().any(|finding| finding.mode.is_required()) {
        Ok(ExitCode::from(EXIT_REQUIRED_FINDINGS))
    } else {
        Ok(ExitCode::SUCCESS)
    }
}

/// Writes and flushes, so a full disk or a closed pipe exits 2 rather than
/// panicking in `print!` or being lost when stdout is flushed at exit.
fn write(mut out: impl Write, text: fmt::Arguments<'_>) -> Result<(), RunError> {
    out.write_fmt(text)
        .and_then(|()| out.flush())
        .map_err(RunError::Output)
}

/// An error message for stderr. If stderr cannot be written either, the exit
/// status is all that is left to report it.
fn report_error(message: fmt::Arguments<'_>) {
    let _ = writeln!(io::stderr(), "{message}");
}

/// `Ok(None)` asks for help.
fn parse_args(args: impl Iterator<Item = OsString>) -> Result<Option<Options>, UsageError> {
    let mut options = Options {
        root: None,
        format: Format::Human,
        base_baseline: None,
        renames: None,
        base_architecture: None,
        write_baseline: None,
        write_external_sources: false,
    };
    let mut args = args
        .map(|arg| arg.into_string().map_err(UsageError::NonUtf8Argument))
        .peekable();
    while let Some(arg) = args.next() {
        let arg = arg?;
        let (flag, inline_value) = match arg.split_once('=') {
            Some((flag, value)) if flag.starts_with("--") => (flag.to_owned(), Some(value.into())),
            _ => (arg, None),
        };
        let mut value = || match inline_value.clone() {
            Some(value) => Ok(value),
            None => args
                .next()
                .unwrap_or_else(|| Err(UsageError::MissingValue(flag.clone()))),
        };
        match flag.as_str() {
            "-h" | "--help" => return Ok(None),
            "--root" => options.root = Some(PathBuf::from(value()?)),
            "--format" => options.format = value()?.parse()?,
            "--base-baseline" => options.base_baseline = Some(PathBuf::from(value()?)),
            "--renames" => options.renames = Some(PathBuf::from(value()?)),
            "--base-architecture" => options.base_architecture = Some(PathBuf::from(value()?)),
            // A table is only ever given after `=`, so a following argument
            // is never taken as one; after a bare `--write-baseline`, the
            // error says how to name it.
            "--write-baseline" => {
                if inline_value.is_none()
                    && let Some(Ok(next)) =
                        args.next_if(|arg| arg.as_ref().is_ok_and(|arg| !arg.starts_with('-')))
                {
                    return Err(UsageError::WriteBaselineTable(next));
                }
                options.write_baseline =
                    Some(inline_value.map_or(WriteBaseline::All, WriteBaseline::Table));
            }
            "--write-external-sources" if inline_value.is_none() => {
                options.write_external_sources = true;
            }
            other => return Err(UsageError::UnexpectedArgument(other.to_owned())),
        }
    }
    if options.write_baseline.is_some() {
        if options.base_baseline.is_some() {
            return Err(UsageError::BaseWithWriteBaseline("--base-baseline"));
        }
        if options.renames.is_some() {
            return Err(UsageError::BaseWithWriteBaseline("--renames"));
        }
        if options.base_architecture.is_some() {
            return Err(UsageError::BaseWithWriteBaseline("--base-architecture"));
        }
    }
    if options.renames.is_some() && options.base_baseline.is_none() {
        return Err(UsageError::RenamesWithoutBase);
    }
    Ok(Some(options))
}
