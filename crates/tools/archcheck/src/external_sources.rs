//! Where outside code comes from, listed in one reviewed file.
//!
//! The list is read statically from `MODULE.bazel`, `.bzl` files,
//! `Cargo.lock`, Dockerfiles and download scripts; nothing is evaluated. A
//! tree that differs from the list fails, so a changed source shows up as a
//! changed line of a file that a person approves.
//!
//! In a git checkout the files read are those git tracks or has staged, so an
//! untracked or ignored local file is not a finding.
//!
//! Without a `MODULE.bazel` the check is skipped: a partial copy of the tree
//! does not hold the inputs. The hermetic Bazel test stages them from
//! `bazel/bazel_files_repo.bzl`, which repeats the file rules of
//! `file_sources` and `walk`. That copy holds no `.git`, and the rule that
//! stages it takes untracked files too.

use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsStr,
    fs, io,
    net::IpAddr,
    path::{Path, PathBuf},
    process::Command,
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

/// The part of a URL before its path, from what follows `://`.
fn authority(rest: &str) -> &str {
    rest.split(['/', '?', '#']).next().unwrap_or_default()
}

fn loopback(authority: &str) -> bool {
    let host = authority.rsplit('@').next().unwrap_or_default();
    let host = match host.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or_default(),
        None => host.split(':').next().unwrap_or_default(),
    };
    host == "localhost"
        || host == "0.0.0.0"
        || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// Whether the domain of `authority` is filled in at run time, as in
/// `api.{domain}`, or in `api.` before a concatenation.
fn templated_domain(authority: &str) -> bool {
    let mut rest = authority;
    while let Some((head, _)) = rest
        .strip_suffix('}')
        .and_then(|inner| inner.rsplit_once('{'))
    {
        rest = head.strip_suffix('$').unwrap_or(head);
    }
    (rest != authority || authority.ends_with('.')) && !rest.trim_end_matches('.').contains('.')
}

/// Whether `text` has a digit that is not part of a placeholder's name.
fn digits_outside_braces(text: &str) -> bool {
    let mut depth = 0_usize;
    text.chars().any(|c| {
        match c {
            '{' => depth += 1,
            '}' => depth = depth.saturating_sub(1),
            _ => {}
        }
        depth == 0 && c.is_ascii_digit()
    })
}

/// Whether `rest`, what follows `://`, has a domain filled in at run time and
/// a path that still names what is fetched: a version or a file.
fn names_templated_download(rest: &str) -> bool {
    let authority = authority(rest);
    let path = rest.strip_prefix(authority).unwrap_or_default();
    let file = path.split(['?', '#']).next().unwrap_or_default();
    let extension = file
        .rsplit('/')
        .next()
        .and_then(|name| name.rsplit_once('.'))
        .is_some_and(|(stem, extension)| {
            !stem.is_empty()
                && extension.chars().all(|c| c.is_ascii_alphanumeric())
                && extension.chars().any(|c| c.is_ascii_alphabetic())
        });
    templated_domain(authority) && (digits_outside_braces(path) || extension)
}

/// Whether the literal `text`, which starts after `before`, pins a version
/// of something fetched.
fn pins(before: &str, text: &str) -> bool {
    let digits = |text: &str| text.chars().any(|c| c.is_ascii_digit());
    let url = text.split_once("://").filter(|(scheme, _)| {
        !text.contains(char::is_whitespace)
            && scheme.chars().all(|c| c.is_ascii_alphabetic() || c == '+')
    });
    if let Some((_, rest)) = url {
        let authority = authority(rest);
        if templated_domain(authority) {
            return digits(rest) && names_templated_download(rest);
        }
        return !loopback(authority) && digits(text);
    }
    // In a Python f-string, digits between braces belong to names.
    if before.ends_with('f') {
        return digits_outside_braces(text);
    }
    digits(text)
}

/// The quoted parts of `value`, each with the unquoted text before it. The
/// last may be open, as `pin` trims a closing quote off the whole value.
fn quoted(value: &str) -> Vec<(String, &str)> {
    let mut parts = Vec::new();
    let mut before = String::new();
    let mut rest = value;
    while let Some(at) = rest.find(['"', '\'']) {
        let (head, tail) = rest.split_at(at);
        before.push_str(head);
        let mut tail = tail.chars();
        let Some(quote) = tail.next() else { break };
        let tail = tail.as_str();
        let (body, after) = tail.split_once(quote).unwrap_or((tail, ""));
        parts.push((before.clone(), body));
        rest = after;
    }
    parts
}

/// Whether the command `before` ends in is awk, whose program and files pin
/// nothing.
fn of_awk(before: &str) -> bool {
    let command = before.rsplit(['|', ';', '&', '(', ')']).next();
    let name = command.and_then(|command| command.split_whitespace().next());
    matches!(name, Some("awk" | "gawk" | "mawk"))
}

/// What the shell expansion `${NAME:-default}` falls back to, or `value`.
fn fallback(value: &str) -> &str {
    let Some(inner) = value
        .strip_prefix("${")
        .and_then(|open| open.strip_suffix('}'))
    else {
        return value;
    };
    // `${A:-x}/${B}` is two expansions, not one.
    let mut depth = 0_i32;
    let split = inner.chars().any(|c| {
        depth += i32::from(c == '{') - i32::from(c == '}');
        depth < 0
    });
    let rest = inner.trim_start_matches(|c: char| c.is_ascii_alphanumeric() || c == '_');
    [":-", ":=", "-", "="]
        .iter()
        .find_map(|operator| rest.strip_prefix(operator))
        .filter(|_| !split)
        .map_or(value, fallback)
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
        .any(|part| PINS.contains(&part.to_ascii_uppercase().as_str()))
        // A dated mirror, such as `DEBIAN_SNAPSHOT`; not `SNAPSHOT_EXISTS_SQL`.
        || name.to_ascii_uppercase().ends_with("_SNAPSHOT");
    // Of a call, only a quoted default pins anything.
    let literal = if value.contains('(') {
        // A path appended to a base URL known only at run time is a route.
        let route = |text: &str| {
            text.starts_with('/') && value.contains(".rstrip(\"/\") +") && !value.contains("://")
        };
        quoted(value)
            .into_iter()
            .any(|(before, text)| !of_awk(&before) && !route(text) && pins(&before, text))
    } else {
        let default = fallback(value);
        // A Python f-string keeps its prefix, and may keep a comma.
        let (before, text) = default
            .strip_prefix("f\"")
            .or_else(|| value.strip_prefix("f'"))
            .map_or(("", default), |text| {
                ("f", text.trim_end_matches([',', '"', '\'']))
            });
        !default.starts_with('$') && pins(before, text)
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
        .filter(|url| {
            !url.split_once("://").is_some_and(|(_, rest)| {
                templated_domain(authority(rest)) && !names_templated_download(rest)
            })
        })
        .map(str::to_owned)
        .chain(checksums(line).map(|sum| format!("checksum {sum}")))
        .chain(pin(line))
}

/// The names `$NAME` and `${NAME...}` refer to in `word`.
fn variables(word: &str) -> impl Iterator<Item = &str> {
    word.split('$').skip(1).filter_map(|rest| {
        rest.trim_start_matches('{')
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .next()
    })
}

/// The `ARG` defaults that `FROM` and `--from=` name, directly or through
/// another `ARG`: they choose the image although their line does not say so.
fn image_arguments(lines: &[(String, usize)]) -> Vec<(String, usize)> {
    let mut arguments = Vec::new();
    let mut wanted = Vec::new();
    for (line, number) in lines {
        let mut words = line.split_whitespace();
        let instruction = words.next().map(str::to_ascii_uppercase);
        match instruction.as_deref() {
            Some("ARG") => arguments.extend(words.filter_map(|word| {
                let (name, value) = word.split_once('=')?;
                Some((name, value.trim_matches(['"', '\'']), *number))
            })),
            Some("FROM") => wanted.extend(
                words
                    .filter(|word| !word.starts_with("--"))
                    .flat_map(variables),
            ),
            _ => wanted.extend(
                words
                    .filter_map(|word| word.strip_prefix("--from="))
                    .flat_map(variables),
            ),
        }
    }
    let mut seen = BTreeSet::new();
    while let Some(wanted_name) = wanted.pop() {
        if seen.insert(wanted_name) {
            for (name, value, _) in &arguments {
                if *name == wanted_name {
                    wanted.extend(variables(value));
                }
            }
        }
    }
    arguments
        .into_iter()
        .filter(|(name, value, _)| seen.contains(name) && !value.is_empty())
        .map(|(name, value, number)| (format!("{name}={value}"), number))
        .collect()
}

fn dockerfile_sources(text: &str) -> Vec<(String, usize)> {
    let lines = logical_lines(text);
    let mut out = image_arguments(&lines);
    // The stages before this one, which `--from=` may name, and this one.
    let mut earlier: Vec<String> = Vec::new();
    let mut stage: Option<String> = None;
    for (line, number) in lines {
        let words: Vec<&str> = line.split_whitespace().collect();
        let instruction = words.first().map(|word| word.to_ascii_uppercase());
        if instruction.as_deref() == Some("FROM") {
            earlier.extend(stage.take());
            if let [.., keyword, name] = words.as_slice()
                && keyword.eq_ignore_ascii_case("AS")
            {
                stage = Some(name.to_ascii_lowercase());
            }
        }
        if instruction.as_deref() == Some("FROM") || line.starts_with("# syntax=") {
            out.push((words.join(" "), number));
            continue;
        }
        for word in &words {
            if let Some(image) = word.strip_prefix("--from=")
                // An unqualified name that is no stage, such as `alpine`, is
                // an image or a build context.
                && (image.contains(['/', ':'])
                    || !(image.contains('$')
                        || image.chars().all(|c| c.is_ascii_digit())
                        || earlier.contains(&image.to_ascii_lowercase())))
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
            let field = |key| {
                package
                    .get(key)
                    .and_then(toml::Value::as_str)
                    .unwrap_or_default()
            };
            // A git source names its commit; a registry's does not name what
            // was taken from it.
            let registry = source.starts_with("registry+") || source.starts_with("sparse+");
            let item = if registry {
                format!("{name} {} {source} {}", field("version"), field("checksum"))
            } else {
                format!("{name} {source}")
            };
            (source != CRATES_IO).then(|| (item.trim_end().to_owned(), 1))
        })
        .collect())
}

/// Whether files below a directory of this name are left unread.
fn skipped(directory: &str) -> bool {
    let hidden = directory.starts_with('.') && directory != ".github";
    hidden || directory == "target" || directory == "node_modules"
}

/// The files to read: in a git checkout, those in the index; otherwise, as in
/// the staged copy the Bazel test reads, every file.
fn candidates(root: &Path) -> Result<Vec<PathBuf>, LoadError> {
    let mut paths = Vec::new();
    if !root.join(".git").exists() {
        walk(root, &mut paths)?;
        return Ok(paths);
    }
    let read_error = |source| LoadError::Read {
        path: root.to_path_buf(),
        source,
    };
    let output = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["ls-files", "-z", "--cached"])
        // Find the repository from `root`; a hook's index still applies.
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .output()
        .map_err(|error| {
            read_error(io::Error::other(format!(
                "git ls-files did not run: {error}"
            )))
        })?;
    if !output.status.success() {
        return Err(read_error(io::Error::other(format!(
            "git ls-files failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))));
    }
    for path in String::from_utf8_lossy(&output.stdout).split_terminator('\0') {
        let mut directories = path.split('/');
        directories.next_back();
        if directories.any(skipped) {
            continue;
        }
        let path = root.join(path);
        // A deleted file is still in the index; symlinks are skipped.
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.is_file() => paths.push(path),
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(source) => return Err(LoadError::Read { path, source }),
        }
    }
    Ok(paths)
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
            if !skipped(&name) {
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
    let mut paths = candidates(root)?;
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
