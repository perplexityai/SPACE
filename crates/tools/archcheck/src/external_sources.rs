//! Where outside code comes from, listed in one reviewed file.
//!
//! The list is read statically from `MODULE.bazel`, `.bzl` files,
//! `Cargo.lock`, Dockerfiles and download scripts; nothing is evaluated. A
//! tree that differs from the list fails, so a changed source shows up as a
//! changed line of a file that a person approves.
//!
//! Without a `MODULE.bazel` the check is skipped: a partial copy of the tree
//! does not hold the inputs. The hermetic Bazel test stages them from
//! `bazel/bazel_files_repo.bzl`, which repeats the file rules of
//! `file_sources` and `walk`.

use std::{
    collections::BTreeMap,
    ffi::OsStr,
    fs,
    path::{Path, PathBuf},
};

use crate::{
    config::ExternalSourcesConfig,
    context::{LoadError, read},
    finding::{Finding, Location},
};

const RULE: &str = "external_sources";

/// Written at the top of the list.
const HEADER: &str = "\
# Where outside code comes from: one line per source, per file.
# Regenerate with `cargo arch --write-external-sources`. A person reviews every
# change to this file.
";

const CRATES_IO: &str = "registry+https://github.com/rust-lang/crates.io-index";

/// Keys whose presence in a Starlark statement pins or names a source.
const KEYS: &[&str] = &[
    "sha256",
    "sha512",
    "integrity",
    "digest",
    "sum",
    "commit",
    "remote",
    "registry",
    "index_url",
    "extra_index_urls",
];

/// Calls in a module file that name where dependencies are resolved from.
const MODULE_CALLS: &[&str] = &[
    "download",
    "from_cargo",
    "from_file",
    "from_lock",
    "include",
    "npm_translate_lock",
    "parse",
    "use_repo_rule",
];

/// Names, as parts of a shell or Python variable, that select what is fetched.
const PINS: &[&str] = &[
    "CHECKSUM", "COMMIT", "DIGEST", "IMAGE", "REF", "SHA", "SHA256", "SHA512", "TAG", "URL",
    "VERSION",
];

/// Source to the first line that names it.
type Sources = BTreeMap<String, (String, usize)>;

/// One logical Starlark line.
#[derive(Default)]
struct Statement {
    /// Comments and layout removed.
    text: String,
    /// The same without string contents.
    code: String,
    strings: Vec<String>,
    line: usize,
}

fn statements(source: &str) -> Vec<Statement> {
    let mut out = Vec::new();
    let mut current = Statement::default();
    let mut chars = source.chars().peekable();
    let (mut line, mut depth, mut space) = (1_usize, 0_usize, false);
    while let Some(c) = chars.next() {
        match c {
            '#' => while chars.next_if(|next| *next != '\n').is_some() {},
            '\n' => {
                line += 1;
                if depth > 0 {
                    space = true;
                } else if !current.text.is_empty() {
                    out.push(std::mem::take(&mut current));
                    space = false;
                }
            }
            '\\' if chars.next_if_eq(&'\n').is_some() => line += 1,
            c if c.is_whitespace() => space = true,
            c => {
                if current.text.is_empty() {
                    current.line = line;
                } else if space
                    && !current.text.ends_with(['(', '[', '{'])
                    && !matches!(c, ')' | ']' | '}' | ',')
                {
                    current.text.push(' ');
                }
                space = false;
                if matches!(c, ')' | ']' | '}') {
                    depth = depth.saturating_sub(1);
                    if current.text.ends_with(',') {
                        current.text.pop();
                        current.code.pop();
                    }
                }
                if matches!(c, '(' | '[' | '{') {
                    depth += 1;
                }
                current.text.push(c);
                current.code.push(c);
                if c == '"' || c == '\'' {
                    let triple = chars.peek() == Some(&c) && {
                        let mut ahead = chars.clone();
                        ahead.next();
                        ahead.peek() == Some(&c)
                    };
                    let width = if triple { 3 } else { 1 };
                    for _ in 1..width {
                        chars.next();
                        current.text.push(c);
                    }
                    let mut value = String::new();
                    let mut seen = 0;
                    while seen < width {
                        let Some(next) = chars.next() else { break };
                        // The list holds one source per line.
                        if next == '\n' {
                            line += 1;
                            current.text.push_str("\\n");
                        } else {
                            current.text.push(next);
                        }
                        if next == c {
                            seen += 1;
                            continue;
                        }
                        seen = 0;
                        value.push(next);
                        if next == '\\'
                            && let Some(escaped) = chars.next()
                        {
                            current.text.push(escaped);
                            value.push(escaped);
                        }
                    }
                    current.strings.push(value);
                    current.code.push(c);
                }
            }
        }
    }
    if !current.text.is_empty() {
        out.push(current);
    }
    out
}

/// The URLs in `text` whose host is not this machine or a variable.
fn urls(text: &str) -> impl Iterator<Item = &str> {
    text.split(|c: char| c.is_whitespace() || "\"'`<>()[],;|".contains(c))
        .filter(|word| {
            let Some((scheme, rest)) = word.split_once("://") else {
                return false;
            };
            let host = rest.split(['/', ':', '?']).next().unwrap_or_default();
            (scheme.ends_with("http") || scheme.ends_with("https") || scheme.ends_with("git"))
                && host.contains('.')
                && !host.starts_with('$')
                && !host.starts_with('{')
                && !host.starts_with("127.")
                && host != "0.0.0.0"
                && !host.ends_with(".local")
                && !host.ends_with(".svc")
                && !host.ends_with("example.com")
                && !host.ends_with(".test")
                && !host.ends_with(".invalid")
        })
}

/// Whether `code` passes or sets `key`.
fn names_key(code: &str, key: &str) -> bool {
    code.match_indices(key).any(|(at, _)| {
        let before = code.get(..at).and_then(|head| head.chars().next_back());
        let after = code.get(at + key.len()..).unwrap_or_default().trim_start();
        !before.is_some_and(|c| c.is_alphanumeric() || c == '_')
            && after.starts_with('=')
            && !after.starts_with("==")
    })
}

/// The last name of the function a statement calls first.
fn called(code: &str) -> Option<&str> {
    let head = code.split_once('(')?.0;
    let head = head.rsplit(['=', ' ']).next()?;
    head.rsplit('.').next()
}

fn module_sources(text: &str) -> Vec<(String, usize)> {
    statements(text)
        .into_iter()
        .filter(|statement| {
            let call = called(&statement.code).unwrap_or_default();
            statement.strings.iter().any(|s| urls(s).next().is_some())
                || KEYS.iter().any(|key| names_key(&statement.code, key))
                || call.ends_with("_override")
                || MODULE_CALLS.contains(&call)
        })
        .map(|statement| (statement.text, statement.line))
        .collect()
}

fn bzl_sources(text: &str) -> Vec<(String, usize)> {
    statements(text)
        .into_iter()
        // A docstring mentions a URL without fetching it.
        .filter(|statement| !statement.text.starts_with(['"', '\'']))
        .filter(|statement| {
            statement.code.contains(".download(")
                || statement.code.contains(".download_and_extract(")
                || statement.strings.iter().any(|s| urls(s).next().is_some())
        })
        .map(|statement| (statement.text, statement.line))
        .collect()
}

/// `NAME=value` where `NAME` selects what is fetched and `value` is literal.
fn pin(line: &str) -> Option<String> {
    let line = line.trim();
    let line = ["export ", "readonly ", "local ", "ARG ", "ENV "]
        .iter()
        .find_map(|prefix| line.strip_prefix(prefix))
        .unwrap_or(line);
    let (name, value) = line.split_once('=')?;
    let name = name.trim();
    let value = value.trim().trim_matches(['"', '\'']);
    let is_name = !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    let selects = name
        .split('_')
        .any(|part| PINS.contains(&part.to_ascii_uppercase().as_str()));
    let digits = |text: &str| text.chars().any(|c| c.is_ascii_digit());
    // Of a call, only a quoted default pins anything.
    let literal = if value.contains('(') {
        value.split(['"', '\'']).skip(1).step_by(2).any(digits)
    } else {
        digits(value) && !value.starts_with('$')
    };
    (is_name && selects && literal).then(|| format!("{name}={value}"))
}

fn checksums(line: &str) -> impl Iterator<Item = &str> {
    line.split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|word| {
            matches!(word.len(), 64 | 128) && word.chars().all(|c| c.is_ascii_hexdigit())
        })
}

/// Lines with their continuations joined, comments dropped.
fn logical_lines(text: &str) -> Vec<(String, usize)> {
    let mut out: Vec<(String, usize)> = Vec::new();
    let mut open = false;
    for (index, line) in text.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.starts_with('#') && !trimmed.starts_with("# syntax=") {
            continue;
        }
        let continues = trimmed.ends_with('\\');
        let part = trimmed.trim_end_matches('\\').trim();
        match out.last_mut() {
            Some((joined, _)) if open => {
                joined.push(' ');
                joined.push_str(part);
            }
            _ => out.push((part.to_owned(), index + 1)),
        }
        open = continues;
    }
    out
}

fn fetched(line: &str) -> impl Iterator<Item = String> {
    urls(line)
        .map(str::to_owned)
        .chain(checksums(line).map(|sum| format!("checksum {sum}")))
        .chain(pin(line))
}

fn dockerfile_sources(text: &str) -> Vec<(String, usize)> {
    let mut out = Vec::new();
    for (line, number) in logical_lines(text) {
        let words: Vec<&str> = line.split_whitespace().collect();
        let instruction = words.first().map(|word| word.to_ascii_uppercase());
        if instruction.as_deref() == Some("FROM") || line.starts_with("# syntax=") {
            out.push((words.join(" "), number));
            continue;
        }
        for word in &words {
            if let Some(image) = word.strip_prefix("--from=")
                && image.contains(['/', ':'])
            {
                out.push(((*word).to_owned(), number));
            }
        }
        out.extend(fetched(&line).map(|item| (item, number)));
    }
    out
}

/// What a script fetches, if it fetches anything from a literal URL.
fn script_sources(text: &str) -> Vec<(String, usize)> {
    const FETCHERS: &[&str] = &["curl", "wget", "urlretrieve", "urlopen", "requests.get"];
    let lines = logical_lines(text);
    let downloads = lines
        .iter()
        .any(|(line, _)| FETCHERS.iter().any(|fetcher| line.contains(fetcher)));
    if !downloads || !lines.iter().any(|(line, _)| urls(line).next().is_some()) {
        return Vec::new();
    }
    lines
        .iter()
        .flat_map(|(line, number)| fetched(line).map(|item| (item, *number)))
        .collect()
}

fn lock_sources(path: &Path, text: &str) -> Result<Vec<(String, usize)>, LoadError> {
    let lock: toml::Table = toml::from_str(text).map_err(|source| LoadError::Parse {
        path: path.to_path_buf(),
        source,
    })?;
    let packages = lock.get("package").and_then(toml::Value::as_array);
    Ok(packages
        .into_iter()
        .flatten()
        .filter_map(|package| {
            let source = package.get("source")?.as_str()?;
            let name = package.get("name")?.as_str()?;
            (source != CRATES_IO).then(|| (format!("{name} {source}"), 1))
        })
        .collect())
}

/// Every file below `dir`, skipping build output and hidden directories other
/// than `.github`. Symlinks are skipped.
fn walk(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), LoadError> {
    let read_error = |source| LoadError::Read {
        path: dir.to_path_buf(),
        source,
    };
    for entry in fs::read_dir(dir).map_err(read_error)? {
        let entry = entry.map_err(read_error)?;
        let file_type = entry.file_type().map_err(read_error)?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if file_type.is_dir() {
            let hidden = name.starts_with('.') && name != ".github";
            if !hidden && name != "target" && name != "node_modules" {
                walk(&entry.path(), out)?;
            }
        } else if file_type.is_file() {
            out.push(entry.path());
        }
    }
    Ok(())
}

fn file_sources(root: &Path, path: &str) -> Result<Vec<(String, usize)>, LoadError> {
    let relative = Path::new(path);
    let name = relative.file_name().and_then(OsStr::to_str).unwrap_or("");
    let extension = relative.extension().and_then(OsStr::to_str).unwrap_or("");
    type Reader = fn(&str) -> Vec<(String, usize)>;
    let reader: Reader = if name == "MODULE.bazel" || name.ends_with(".MODULE.bazel") {
        module_sources
    } else if extension == "bzl" {
        bzl_sources
    } else if (name.contains("Dockerfile") || name.contains("Containerfile"))
        && extension != "dockerignore"
    {
        dockerfile_sources
    } else if matches!(extension, "sh" | "py")
        || name == "Makefile"
        || name.ends_with(".pkr.hcl")
        || (path.starts_with(".github/") && matches!(extension, "yml" | "yaml"))
    {
        script_sources
    } else if name == "Cargo.lock" {
        return lock_sources(&root.join(path), &read(&root.join(path))?);
    } else {
        return Ok(Vec::new());
    };
    Ok(reader(&read(&root.join(path))?))
}

/// Every source the tree names, as `path: source`.
fn scan(root: &Path) -> Result<Sources, LoadError> {
    let mut paths = Vec::new();
    walk(root, &mut paths)?;
    paths.sort();
    let mut sources = Sources::new();
    for path in paths {
        let Some(path) = path.strip_prefix(root).ok().and_then(Path::to_str) else {
            continue;
        };
        for (source, line) in file_sources(root, path)? {
            sources
                .entry(format!("{path}: {source}"))
                .or_insert((path.to_owned(), line));
        }
    }
    Ok(sources)
}

fn applies(root: &Path) -> bool {
    root.join("MODULE.bazel").is_file()
}

/// The findings of the list at `config.list`, or `None` when the tree does not
/// hold the check's inputs.
pub fn check(
    root: &Path,
    config: &ExternalSourcesConfig,
) -> Result<Option<Vec<Finding>>, LoadError> {
    if !applies(root) {
        return Ok(None);
    }
    let found = scan(root)?;
    let list = root.join(&config.list);
    let text = if list.is_file() {
        read(&list)?
    } else {
        String::new()
    };
    let listed: BTreeMap<&str, usize> = text
        .lines()
        .enumerate()
        .filter(|(_, line)| !line.starts_with('#') && !line.is_empty())
        .map(|(index, line)| (line, index + 1))
        .collect();
    let finding = |behaviour, path: &str, line, detail| Finding {
        rule: RULE,
        instance: None,
        behaviour,
        path: path.to_owned(),
        detail,
        mode: config.mode,
        location: Location {
            path: path.to_owned(),
            line,
        },
    };
    let mut findings: Vec<Finding> = found
        .iter()
        .filter(|(source, _)| !listed.contains_key(source.as_str()))
        .map(|(source, (path, line))| {
            finding(
                "unlisted",
                path,
                *line,
                format!(
                    ": `{source}` is not in {}. A person approves where outside code comes from: \
                     run `cargo arch --write-external-sources` and have the diff reviewed.",
                    config.list
                ),
            )
        })
        .collect();
    findings.extend(
        listed
            .iter()
            .filter(|(source, _)| !found.contains_key(**source))
            .map(|(source, line)| {
                finding(
                    "stale_entries",
                    &config.list,
                    *line,
                    format!(": `{source}` is gone. Run `cargo arch --write-external-sources`."),
                )
            }),
    );
    Ok(Some(findings))
}

/// Writes the list; the number of sources, or `None` without the inputs.
pub fn write(root: &Path, config: &ExternalSourcesConfig) -> Result<Option<usize>, LoadError> {
    if !applies(root) {
        return Ok(None);
    }
    let found = scan(root)?;
    let mut text = HEADER.to_owned();
    for source in found.keys() {
        text.push_str(source);
        text.push('\n');
    }
    let path = root.join(&config.list);
    fs::write(&path, text).map_err(|source| LoadError::Read { path, source })?;
    Ok(Some(found.len()))
}

#[cfg(test)]
mod tests;
