//! A test does not pass by returning before it asserts anything.
//!
//! `no_crossing` asks each `return` that leaves a test early for an entry in
//! `[test_early_return]`, unless a configured gate guards it. A gate is named
//! by its full path, because it must fail the run rather than skip where CI
//! provides what it asks for:
//!
//! - `unless`: `if !gate() { return }`, the test may not run here.
//! - `when`: `if gate() { return }`, the test already ran in a child.
//! - `fixtures`: `let Some(x) = gate() else { return }`, and the `None` arm of
//!   a `match` on it.
//!
//! A function of the workspace is a gate too when it can only pass a gate's
//! answer on: a `bool` function that ends in a gate's call, or one returning
//! an `Option` that calls a fixture gate and writes `None` only where a gate
//! allows a return.
//!
//! The last statement of a test and a `return` in a `#[should_panic]` test
//! cannot make it pass early. Closures, nested functions and `async` blocks
//! that `block_on` does not run return from themselves. The rule does not see
//! a test that skips its assertions with `if probe { … }` and no `return`, a
//! `return` that a macro's expansion adds, or a gate that another crate
//! re-exports with `pub use` below a module this rule cannot follow. After
//! `report()?;` for a configured `reports` gate, the rest of that block may
//! return: the run fails there unless it opted out of the dependency.

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    baseline::Baseline,
    config::{RulesConfig, TestEarlyReturnConfig},
    context::{Context, Crate},
    finding::Finding,
    rules::{
        NotAdded, Rule,
        identity::{self, Ratchet, Violation},
        lex::{self, Tree},
    },
};

pub struct TestEarlyReturn;

impl TestEarlyReturn {
    /// The rule's name, as in its finding codes and baseline table.
    pub const NAME: &'static str = "test_early_return";
}

mod reasons;

const RULE: &str = TestEarlyReturn::NAME;

/// The most of a condition an identity quotes.
const QUOTED: usize = 90;

/// How a file's code names things.
#[derive(Default)]
struct Names {
    /// The file's module path, its crate's library name first.
    module: Vec<String>,
    /// What each `use` brings into scope, by the name it takes.
    uses: BTreeMap<String, Vec<String>>,
    globs: Vec<Vec<String>>,
    /// The functions the file defines.
    functions: BTreeSet<String>,
    /// The inline modules the file declares.
    inline: BTreeSet<String>,
}

impl Names {
    fn read(module: Vec<String>, trees: &[Tree]) -> Self {
        let mut names = Self {
            module,
            ..Self::default()
        };
        names.declarations(trees);
        names
    }

    fn declarations(&mut self, trees: &[Tree]) {
        for (index, tree) in trees.iter().enumerate() {
            match tree {
                Tree::Ident(word, _) if word == "use" => {
                    let rest = trees.get(index + 1..).unwrap_or_default();
                    let end = rest.iter().position(|tree| tree.is_punct(';'));
                    self.import(&[], rest.get(..end.unwrap_or(0)).unwrap_or_default());
                }
                Tree::Ident(word, _) if word == "fn" => {
                    if let Some(name) = trees.get(index + 1).and_then(Tree::ident) {
                        self.functions.insert(name.to_owned());
                    }
                }
                Tree::Ident(word, _) if word == "mod" => {
                    if let Some(name) = trees.get(index + 1).and_then(Tree::ident)
                        && trees.get(index + 2).is_some_and(|t| t.group('{').is_some())
                    {
                        self.inline.insert(name.to_owned());
                    }
                }
                Tree::Group(_, inner, _) => self.declarations(inner),
                _ => {}
            }
        }
    }

    /// One `use` tree below `prefix`.
    fn import(&mut self, prefix: &[String], trees: &[Tree]) {
        let mut path = prefix.to_vec();
        let mut index = 0;
        while let Some(tree) = trees.get(index) {
            index += 1;
            match tree {
                Tree::Ident(word, _) if word == "as" => {
                    if path.last().is_some_and(|last| last == "self") {
                        path.pop();
                    }
                    if let Some(alias) = trees.get(index).and_then(Tree::ident) {
                        self.uses.insert(alias.to_owned(), path);
                    }
                    return;
                }
                Tree::Ident(word, _) => path.push(word.clone()),
                Tree::Punct('*', _) => {
                    self.globs.push(path);
                    return;
                }
                Tree::Group('{', inner, _) => {
                    for part in inner.split(|tree| tree.is_punct(',')) {
                        self.import(&path, part);
                    }
                    return;
                }
                _ => {}
            }
        }
        if path.last().is_some_and(|last| last == "self") {
            path.pop();
        }
        if let Some(name) = path.last() {
            self.uses.insert(name.clone(), path);
        }
    }

    /// `path` with a leading `crate`, `self` or `super` replaced. `super` in
    /// an inline module names the file's own, so both readings are returned.
    fn absolute(&self, path: &[String]) -> Vec<String> {
        let Some(first) = path.first() else {
            return Vec::new();
        };
        let tail = |from: usize| path.get(from..).unwrap_or_default();
        let join = |base: &[String], tail: &[String]| [base, tail].concat().join("::");
        match first.as_str() {
            "crate" => vec![join(self.module.get(..1).unwrap_or_default(), tail(1))],
            "self" => vec![join(&self.module, tail(1))],
            "super" => {
                let supers = path.iter().take_while(|part| *part == "super").count();
                [supers, supers - 1]
                    .iter()
                    .map(|&up| {
                        let kept = self.module.len().saturating_sub(up).max(1);
                        join(self.module.get(..kept).unwrap_or_default(), tail(supers))
                    })
                    .collect()
            }
            // Another crate's path, or one below a module of this file.
            _ => vec![path.join("::"), join(&self.module, path)],
        }
    }

    /// The full paths a call of `path` can name.
    fn resolve(&self, path: &[String]) -> Vec<String> {
        let Some((first, rest)) = path.split_first() else {
            return Vec::new();
        };
        if let Some(imported) = self.uses.get(first) {
            return self.absolute(&[imported.as_slice(), rest].concat());
        }
        if rest.is_empty() {
            if self.functions.contains(first) {
                return vec![format!("{}::{first}", self.module.join("::"))];
            }
            return self
                .globs
                .iter()
                .flat_map(|glob| self.absolute(&[glob.as_slice(), path].concat()))
                .collect();
        }
        let mut paths = self.absolute(path);
        let local = self
            .globs
            .iter()
            .flat_map(|glob| self.absolute(&[glob.as_slice(), path].concat()));
        paths.extend(local.collect::<Vec<_>>());
        paths
    }

    /// The call `trees` start with, and the trees after its arguments.
    fn call<'a>(&self, trees: &'a [Tree]) -> Option<(Vec<String>, &'a [Tree])> {
        let mut path = Vec::new();
        let mut index = 0;
        loop {
            path.push(trees.get(index)?.ident()?.to_owned());
            index += 1;
            if !(trees.get(index)?.is_punct(':') && trees.get(index + 1)?.is_punct(':')) {
                break;
            }
            index += 2;
        }
        trees.get(index)?.group('(')?;
        Some((
            self.resolve(&path),
            trees.get(index + 1..).unwrap_or_default(),
        ))
    }

    /// Whether `trees` are one call of a path in `gates`, with nothing after it
    /// but `.await`, `?`, `.unwrap()` and `.expect(…)`.
    fn is_call_of(&self, trees: &[Tree], gates: &[String]) -> bool {
        let Some((paths, rest)) = self.call(trees) else {
            return false;
        };
        paths.iter().any(|path| gates.contains(path))
            && rest.iter().all(|tree| {
                tree.is_punct('.')
                    || tree.is_punct('?')
                    || tree.group('(').is_some()
                    || matches!(tree.ident(), Some("await" | "unwrap" | "expect"))
            })
    }

    /// Whether the condition of an `if` holds only when a gate says to leave.
    fn gated(&self, condition: &[Tree], config: &TestEarlyReturnConfig) -> bool {
        split(condition, '|').all(|either| {
            split(either, '&').any(|mut conjunct| {
                if let [Tree::Group('(', inner, _)] = conjunct {
                    return self.gated(inner, config);
                }
                let negated = conjunct.first().is_some_and(|tree| tree.is_punct('!'));
                if negated {
                    conjunct = conjunct.get(1..).unwrap_or_default();
                }
                let gates = if negated {
                    &config.unless
                } else {
                    &config.when
                };
                self.is_call_of(conjunct, gates)
            })
        })
    }
}

/// The type an `impl` block is for: the last name outside `<…>` before its
/// body or `where`.
fn implemented(trees: &[Tree]) -> Option<&str> {
    let mut depth = 0_usize;
    let mut name = None;
    for tree in trees {
        match tree {
            Tree::Punct('<', _) => depth += 1,
            Tree::Punct('>', _) => depth = depth.saturating_sub(1),
            Tree::Ident(word, _) if word == "where" => break,
            Tree::Ident(word, _) if depth == 0 => name = Some(word.as_str()),
            _ => {}
        }
    }
    name
}

/// Calls `found` with each function among `trees` that has a body and a
/// return type: the inline modules around it, the type it is a method of,
/// its name, its return type and its body.
fn functions<'a>(
    trees: &'a [Tree],
    modules: &[&'a str],
    of: Option<&'a str>,
    found: &mut impl FnMut(&[&'a str], Option<&'a str>, &'a str, &'a [Tree], &'a [Tree]),
) {
    let mut index = 0;
    while let Some(tree) = trees.get(index) {
        index += 1;
        match tree {
            Tree::Ident(word, _) if word == "fn" => {
                let Some(name) = trees.get(index).and_then(Tree::ident) else {
                    continue;
                };
                let rest = trees.get(index..).unwrap_or_default();
                let end = rest
                    .iter()
                    .position(|tree| tree.group('{').is_some() || tree.is_punct(';'));
                let Some(end) = end else {
                    continue;
                };
                let signature = rest.get(..end).unwrap_or_default();
                let arrow = signature
                    .windows(2)
                    .position(|pair| matches!(pair, [a, b] if a.is_punct('-') && b.is_punct('>')));
                if let (Some(arrow), Some(body)) =
                    (arrow, rest.get(end).and_then(|tree| tree.group('{')))
                {
                    let returns = signature.get(arrow + 2..).unwrap_or_default();
                    found(modules, of, name, returns, body);
                }
                index += end + 1;
            }
            Tree::Ident(word, _) if word == "mod" || word == "impl" => {
                let Some(open) = brace(trees, index) else {
                    continue;
                };
                let header = trees.get(index..open).unwrap_or_default();
                if header.iter().any(|tree| tree.is_punct(';')) {
                    continue;
                }
                let inner = trees.get(open).and_then(|tree| tree.group('{'));
                let inner = inner.unwrap_or_default();
                if word == "impl" {
                    functions(inner, modules, implemented(header), found);
                } else {
                    let name = header.first().and_then(Tree::ident).unwrap_or("_");
                    functions(inner, &[modules, &[name]].concat(), None, found);
                }
                index = open + 1;
            }
            Tree::Group(_, inner, _) => functions(inner, modules, of, found),
            _ => {}
        }
    }
}

/// Whether the last expression of `body` is a call of one of `gates`, bare or
/// in `Ok(…)`, and no `return` can answer before it.
fn ends_in(names: &Names, body: &[Tree], gates: &[String]) -> bool {
    fn returns(trees: &[Tree]) -> bool {
        trees.iter().any(|tree| match tree {
            Tree::Group(_, inner, _) => returns(inner),
            tree => tree.ident() == Some("return"),
        })
    }
    if returns(body) {
        return false;
    }
    let mut tail = body;
    if let [.., ok, Tree::Group('(', inner, _)] = body
        && ok.ident() == Some("Ok")
    {
        tail = inner;
    }
    // A statement, or a block that is one, ends before the call.
    (0..tail.len()).any(|at| {
        let starts = at
            .checked_sub(1)
            .and_then(|before| tail.get(before))
            .is_none_or(|before| before.is_punct(';') || before.group('{').is_some());
        starts && names.is_call_of(tail.get(at..).unwrap_or_default(), gates)
    })
}

/// Adds to `list` the names `use` gives its gates in the file of `names`.
fn reexported(names: &Names, list: &mut Vec<String>) -> bool {
    let file = names.module.join("::");
    let mut more = Vec::new();
    for (alias, path) in &names.uses {
        if names.absolute(path).iter().any(|path| list.contains(path)) {
            more.push(format!("{file}::{alias}"));
        }
    }
    for glob in names.globs.iter().flat_map(|glob| names.absolute(glob)) {
        let inside = list
            .iter()
            .filter_map(|gate| gate.strip_prefix(&glob)?.strip_prefix("::"))
            .filter(|rest| !rest.contains("::"));
        more.extend(inside.map(|name| format!("{file}::{name}")));
    }
    let inline = |path: &String| {
        let (_, name) = path.rsplit_once("::")?;
        Some((name.to_owned(), path.clone()))
    };
    for (name, _) in more.clone().iter().filter_map(inline) {
        more.extend(
            names
                .inline
                .iter()
                .map(|module| format!("{file}::{module}::{name}")),
        );
    }
    let before = list.len();
    for path in more {
        if !list.contains(&path) {
            list.push(path);
        }
    }
    list.len() != before
}

/// Whether the value that starts `trees` is `Some(…)` and nothing more, so no
/// method can turn it into `None`.
fn is_some_call(trees: &[Tree]) -> bool {
    matches!(trees, [some, Tree::Group('(', _, _), rest @ ..]
        if some.ident() == Some("Some")
            && rest.first().is_none_or(|next| next.is_punct(',') || next.is_punct(';')))
}

/// Whether the value `body` ends in is one a fixture may give: `Some`, or
/// what a fixture gate answered.
fn ends_as_fixture(names: &Names, body: &[Tree], fixtures: &[String]) -> bool {
    let some = |name: &Tree, group: &Tree| match (name.ident(), group.group('(')) {
        (Some("Some"), Some(_)) => true,
        (Some("Ok"), Some(inner)) => is_some_call(inner),
        _ => false,
    };
    if mapped_to_some(body) || matches!(body, [.., name, group] if some(name, group)) {
        return true;
    }
    (0..body.len()).any(|at| {
        let starts = at
            .checked_sub(1)
            .and_then(|before| body.get(before))
            .is_none_or(|before| before.is_punct(';') || before.group('{').is_some());
        let rest = body.get(at..).unwrap_or_default();
        starts
            && match rest {
                [keyword, scrutinee @ .., arms]
                    if keyword.ident() == Some("match") && arms.group('{').is_some() =>
                {
                    names.is_call_of(scrutinee, fixtures)
                        && match_arms(arms.group('{').unwrap_or_default())
                            .iter()
                            .all(|(_, value)| answers_fixture(names, value, fixtures))
                }
                _ => names.is_call_of(rest, fixtures),
            }
    })
}

/// Whether a match arm's `value` is one a fixture may give, or never returns.
/// A `None` is left to the walk.
fn answers_fixture(names: &Names, value: &[Tree], fixtures: &[String]) -> bool {
    match value {
        [Tree::Group('{', inner, _)] => {
            let last = inner
                .rsplit(|tree| tree.is_punct(';'))
                .find(|statement| !statement.is_empty())
                .unwrap_or_default();
            inner.last().and_then(Tree::ident) == Some("None")
                || ends_as_fixture(names, inner, fixtures)
                || answers_fixture(names, last, fixtures)
        }
        [word, ..] if word.ident() == Some("return") => true,
        [word, bang, _] if bang.is_punct('!') => {
            matches!(word.ident(), Some("panic" | "unreachable"))
        }
        [none] => none.ident() == Some("None") || names.is_call_of(value, fixtures),
        [name, Tree::Group('(', inner, _)] if matches!(name.ident(), Some("Some" | "Err")) => {
            !inner.is_empty()
        }
        [ok, Tree::Group('(', inner, _)] if ok.ident() == Some("Ok") => {
            answers_fixture(names, inner, fixtures)
        }
        _ => mapped_to_some(value) || names.is_call_of(value, fixtures),
    }
}

/// Each arm of a `match` body, as its pattern and its value.
fn match_arms(trees: &[Tree]) -> Vec<(&[Tree], &[Tree])> {
    let mut arms = Vec::new();
    let (mut start, mut index) = (0, 0);
    while index < trees.len() {
        let arrow = trees.get(index).is_some_and(|t| t.is_punct('='))
            && trees.get(index + 1).is_some_and(|t| t.is_punct('>'));
        if !arrow {
            index += 1;
            continue;
        }
        let pattern = trees.get(start..index).unwrap_or_default();
        let from = index + 2;
        let end = if trees.get(from).is_some_and(|t| t.group('{').is_some()) {
            from + 1
        } else {
            trees
                .get(from..)
                .unwrap_or_default()
                .iter()
                .position(|tree| tree.is_punct(','))
                .map_or(trees.len(), |at| from + at)
        };
        arms.push((pattern, trees.get(from..end).unwrap_or_default()));
        index = end + usize::from(trees.get(end).is_some_and(|t| t.is_punct(',')));
        start = index;
    }
    arms
}

/// Whether `pattern` can match a `None` or an `Err`.
fn names_absence(pattern: &[Tree]) -> bool {
    pattern.iter().any(|tree| match tree {
        Tree::Group(_, inner, _) => names_absence(inner),
        tree => matches!(tree.ident(), Some("None" | "Err")),
    })
}

/// Whether `trees` end in `.map(Some)`.
fn mapped_to_some(trees: &[Tree]) -> bool {
    matches!(trees, [.., map, Tree::Group('(', inner, _)]
        if map.ident() == Some("map") && matches!(inner.as_slice(), [some] if some.ident() == Some("Some")))
}

/// Whether every `return` in `trees` gives `Some`, an error, or a `None` the
/// walk judges.
fn returns_name_their_value(trees: &[Tree]) -> bool {
    trees.iter().enumerate().all(|(at, tree)| match tree {
        Tree::Group(_, inner, _) => returns_name_their_value(inner),
        Tree::Ident(word, _) if word == "return" => {
            let value = trees.get(at + 1..).unwrap_or_default();
            let length = value.iter().position(|tree| tree.is_punct(';'));
            let value = value
                .get(..length.unwrap_or(value.len()))
                .unwrap_or_default();
            mapped_to_some(value)
                || match (trees.get(at + 1), trees.get(at + 2)) {
                    (Some(Tree::Ident(word, _)), _) if word == "Some" => is_some_call(value),
                    (Some(Tree::Ident(value, _)), _)
                        if matches!(value.as_str(), "None" | "Err") =>
                    {
                        true
                    }
                    (Some(ok), Some(Tree::Group('(', inner, _))) if ok.ident() == Some("Ok") => {
                        inner.first().and_then(Tree::ident) == Some("None") || is_some_call(inner)
                    }
                    _ => false,
                }
        }
        _ => true,
    })
}

/// Whether the outer type of `returns` is `Option`, however it is pathed.
fn is_option(returns: &str) -> bool {
    let path = returns.trim_start_matches("::");
    ["", "std::option::", "core::option::"]
        .iter()
        .any(|prefix| {
            path.strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with("Option"))
        })
}

/// Whether `body`, of a function returning an `Option`, returns `None` only
/// where a gate did.
fn passes_none_on(
    names: &Names,
    body: &[Tree],
    returns: &str,
    gates: &TestEarlyReturnConfig,
    sure: &[String],
) -> bool {
    // In a function that returns the `Option` itself, `?` can return `None`.
    fn propagates(trees: &[Tree]) -> bool {
        trees.iter().any(|tree| match tree {
            Tree::Group(_, inner, _) => propagates(inner),
            tree => tree.is_punct('?'),
        })
    }
    if !returns.contains("Option")
        || (is_option(returns) && propagates(body))
        || !returns_name_their_value(body)
        || !ends_as_fixture(names, body, &[gates.fixtures.as_slice(), sure].concat())
    {
        return false;
    }
    let mut walk = Walk {
        names,
        config: gates,
        test: String::new(),
        found: Vec::new(),
        ungated_nones: Some(0),
        // In a function returning a `Result`, only `Ok(None)` and
        // `return None` give the caller a `None`.
        bare_nones: is_option(returns),
    };
    let place = Place {
        guard: String::new(),
        allowed: false,
        blocking: true,
        okayed: false,
    };
    walk.body(body, &place, false);
    walk.ungated_nones == Some(0)
}

/// Whether `trees` call one of `gates` anywhere.
fn calls_any(names: &Names, trees: &[Tree], gates: &[String]) -> bool {
    (0..trees.len()).any(|at| {
        let starts = at
            .checked_sub(1)
            .and_then(|before| trees.get(before))
            .is_none_or(|before| !before.is_punct(':') && !before.is_punct('.'));
        starts
            && names
                .call(trees.get(at..).unwrap_or_default())
                .is_some_and(|(paths, _)| paths.iter().any(|path| gates.contains(path)))
    }) || trees.iter().any(|tree| match tree {
        Tree::Group(_, inner, _) => calls_any(names, inner, gates),
        _ => false,
    })
}

/// The configured gates and every function of `files` that only passes one
/// on.
fn derive(files: &[(Names, Vec<Tree>)], config: &TestEarlyReturnConfig) -> TestEarlyReturnConfig {
    let mut gates = config.clone();
    // Functions that never return `None`, which a wrapper may end in.
    let mut sure = Vec::new();
    loop {
        let mut added = false;
        for (names, trees) in files {
            added |= reexported(names, &mut gates.unless);
            added |= reexported(names, &mut gates.when);
            added |= reexported(names, &mut gates.fixtures);
            added |= reexported(names, &mut sure);
            functions(trees, &[], None, &mut |modules, of, name, returns, body| {
                let name = of.map_or_else(|| name.to_owned(), |of| format!("{of}::{name}"));
                let file = names.module.join("::");
                let mut paths = vec![format!("{file}::{name}")];
                if !modules.is_empty() {
                    paths.push(format!("{file}::{}::{name}", modules.join("::")));
                }
                let returns = quote(returns);
                let answers = returns.ends_with("bool") || returns.ends_with("bool>");
                let list = if answers && ends_in(names, body, &gates.unless) {
                    &mut gates.unless
                } else if answers && ends_in(names, body, &gates.when) {
                    &mut gates.when
                } else if passes_none_on(names, body, &returns, &gates, &sure) {
                    // Only what asks a fixture gate is one; the rest can
                    // only end a wrapper that does.
                    if calls_any(names, body, &gates.fixtures)
                        || calls_any(names, body, &gates.reports)
                    {
                        &mut gates.fixtures
                    } else {
                        &mut sure
                    }
                } else {
                    return;
                };
                for path in paths {
                    if !list.contains(&path) {
                        list.push(path);
                        added = true;
                    }
                }
            });
        }
        if !added {
            return gates;
        }
    }
}

/// The parts of `trees` between each doubled `operator`.
fn split(trees: &[Tree], operator: char) -> impl Iterator<Item = &[Tree]> {
    let mut parts = Vec::new();
    let (mut start, mut index) = (0, 0);
    while index < trees.len() {
        if trees.get(index).is_some_and(|t| t.is_punct(operator))
            && trees.get(index + 1).is_some_and(|t| t.is_punct(operator))
        {
            parts.push(trees.get(start..index).unwrap_or_default());
            index += 2;
            start = index;
        } else {
            index += 1;
        }
    }
    parts.push(trees.get(start..).unwrap_or_default());
    parts.into_iter()
}

/// `trees` as text that formatting does not change, cut to [`QUOTED`].
fn quote(trees: &[Tree]) -> String {
    fn write(trees: &[Tree], text: &mut String) {
        let mut word = false;
        for tree in trees {
            match tree {
                Tree::Ident(name, _) => {
                    if word {
                        text.push(' ');
                    }
                    text.push_str(name);
                }
                Tree::Punct(punct, _) => text.push(*punct),
                Tree::Str(literal, _, _) => {
                    text.push('"');
                    text.push_str(literal);
                    text.push('"');
                }
                Tree::Other(_) => text.push('_'),
                Tree::Group(open, inner, _) => {
                    text.push(*open);
                    write(inner, text);
                    text.push(match open {
                        '(' => ')',
                        '[' => ']',
                        _ => '}',
                    });
                }
            }
            word = matches!(tree, Tree::Ident(..));
        }
    }
    let mut text = String::new();
    write(trees, &mut text);
    if text.chars().count() > QUOTED {
        text = text.chars().take(QUOTED).chain(['…']).collect();
    }
    text
}

/// Where in a test's body the walk is.
#[derive(Clone)]
struct Place {
    /// What guards the code, as an identity names it.
    guard: String,
    allowed: bool,
    /// In the arguments of `block_on`, whose `async` block is the test.
    blocking: bool,
    /// In the arguments of `Ok`.
    okayed: bool,
}

struct Walk<'a> {
    names: &'a Names,
    config: &'a TestEarlyReturnConfig,
    test: String,
    found: Vec<(String, usize)>,
    /// When judging a wrapper, its `None`s outside a gate's branches.
    ungated_nones: Option<usize>,
    bare_nones: bool,
}

/// The index of the first brace group at or after `from`.
fn brace(trees: &[Tree], from: usize) -> Option<usize> {
    let rest = trees.get(from..)?;
    rest.iter()
        .position(|tree| tree.group('{').is_some())
        .map(|at| from + at)
}

impl Walk<'_> {
    fn body(&mut self, trees: &[Tree], place: &Place, top: bool) {
        let mut place = place.clone();
        let mut index = 0;
        while let Some(tree) = trees.get(index) {
            if self.reports(trees, index) {
                place.allowed = true;
            }
            let place = &place;
            index += 1;
            match tree {
                Tree::Ident(word, _)
                    if word == "None"
                        && !place.allowed
                        && !trees.get(index).is_some_and(|next| next.is_punct('='))
                        && (self.bare_nones
                            || (trees.len() == 1 && place.okayed)
                            || index
                                .checked_sub(2)
                                .and_then(|at| trees.get(at))
                                .and_then(Tree::ident)
                                == Some("return")) =>
                {
                    self.ungated_nones = self.ungated_nones.map(|count| count + 1);
                }
                Tree::Ident(word, line) if word == "return" => {
                    let rest = trees.get(index..).unwrap_or_default();
                    let end = rest.iter().position(|tree| tree.is_punct(';'));
                    let last = top && end.is_none_or(|end| end + 1 == rest.len());
                    // Returning an error fails the test.
                    let fails = rest.first().and_then(Tree::ident) == Some("Err");
                    if !place.allowed && !last && !fails {
                        let identity = format!("{}: return {}", self.test, place.guard);
                        self.found.push((identity, *line));
                    }
                }
                Tree::Ident(word, _) if word == "if" => {
                    index = self.branch(trees, index, place);
                }
                Tree::Ident(word, _) if word == "match" => {
                    if let Some(open) = brace(trees, index) {
                        let scrutinee = trees.get(index..open).unwrap_or_default();
                        self.body(scrutinee, place, false);
                        let arms = trees.get(open).and_then(|tree| tree.group('{'));
                        self.arms(scrutinee, arms.unwrap_or_default(), place);
                        index = open + 1;
                    }
                }
                Tree::Ident(word, _) if word == "let" => {
                    index = self.let_else(trees, index, place);
                }
                Tree::Ident(word, _) if word == "fn" => {
                    index = brace(trees, index).map_or(trees.len(), |open| open + 1);
                }
                Tree::Ident(word, _) if word == "async" => {
                    let moved = trees.get(index).and_then(Tree::ident) == Some("move");
                    let open = index + usize::from(moved);
                    if let Some(block) = trees.get(open).and_then(|tree| tree.group('{')) {
                        if place.blocking {
                            // A future inside this one returns from itself.
                            let mut below = place.clone();
                            below.blocking = false;
                            self.body(block, &below, false);
                        }
                        index = open + 1;
                    }
                }
                // A closure with a return type: its body follows the type.
                Tree::Punct('|', _)
                    if trees.get(index).is_some_and(|next| next.is_punct('-'))
                        && trees.get(index + 1).is_some_and(|next| next.is_punct('>')) =>
                {
                    index = brace(trees, index).map_or(index, |body| body + 1);
                }
                Tree::Punct('|', _)
                    if trees.get(index).is_some_and(|t| t.group('{').is_some())
                        && closes_closure(trees, index - 1) =>
                {
                    index += 1;
                }
                Tree::Group(delimiter, inner, _) => {
                    let mut below = place.clone();
                    let called = index
                        .checked_sub(2)
                        .and_then(|at| trees.get(at))
                        .and_then(Tree::ident);
                    below.okayed = *delimiter == '(' && called == Some("Ok");
                    if *delimiter == '(' && called == Some("block_on") {
                        below.blocking = true;
                    }
                    self.body(inner, &below, false);
                }
                _ => {}
            }
        }
    }

    /// Whether a statement `report(…)?;` starts at `at`, after which the run
    /// has not failed only if it opted out of the dependency.
    fn reports(&self, trees: &[Tree], at: usize) -> bool {
        let starts = at
            .checked_sub(1)
            .and_then(|before| trees.get(before))
            .is_none_or(|before| before.is_punct(';') || before.group('{').is_some());
        let rest = trees.get(at..).unwrap_or_default();
        let Some(end) = rest.iter().position(|tree| tree.is_punct(';')) else {
            return false;
        };
        let statement = rest.get(..end).unwrap_or_default();
        starts
            && statement.last().is_some_and(|tree| tree.is_punct('?'))
            && self.names.is_call_of(statement, &self.config.reports)
    }

    /// An `if`, from its condition; returns where its blocks end.
    fn branch(&mut self, trees: &[Tree], from: usize, place: &Place) -> usize {
        let Some(open) = brace(trees, from) else {
            return from;
        };
        let condition = trees.get(from..open).unwrap_or_default();
        self.body(condition, place, false);
        let mut below = place.clone();
        below.guard = format!("under `if {}`", quote(condition));
        below.allowed |= self.names.gated(condition, self.config);
        if let Some(block) = trees.get(open).and_then(|tree| tree.group('{')) {
            self.body(block, &below, false);
        }
        let mut end = open + 1;
        let otherwise = trees.get(end).and_then(Tree::ident) == Some("else");
        if let Some(block) = trees.get(end + 1).and_then(|tree| tree.group('{'))
            && otherwise
        {
            let mut below = place.clone();
            below.guard = format!("in the else of `if {}`", quote(condition));
            below.allowed |= self.binds_fixture(condition);
            self.body(block, &below, false);
            end += 2;
        }
        end
    }

    /// Whether `pattern = expression` takes what a fixture gate returns.
    fn binds_fixture(&self, binding: &[Tree]) -> bool {
        let Some(equals) = binding.iter().position(|tree| tree.is_punct('=')) else {
            return false;
        };
        let (pattern, expression) = binding.split_at(equals);
        let expression = expression.get(1..).unwrap_or_default();
        !names_absence(pattern) && self.names.is_call_of(expression, &self.config.fixtures)
    }

    /// The `else` block of a `let … else`, if the statement from `from` is
    /// one; returns where the walk goes on.
    fn let_else(&mut self, trees: &[Tree], from: usize, place: &Place) -> usize {
        let rest = trees.get(from..).unwrap_or_default();
        let length = rest.iter().position(|tree| tree.is_punct(';'));
        let statement = rest.get(..length.unwrap_or(rest.len())).unwrap_or_default();
        let Some(at) = statement.len().checked_sub(2) else {
            return from;
        };
        let is_else = statement.get(at).and_then(Tree::ident) == Some("else")
            && !statement.iter().any(|tree| tree.ident() == Some("if"));
        let block = statement.last().and_then(|tree| tree.group('{'));
        let (true, Some(block)) = (is_else, block) else {
            return from;
        };
        let binding = statement.get(..at).unwrap_or_default();
        self.body(binding, place, false);
        let mut below = place.clone();
        below.guard = format!("in the else of `let {}`", quote(binding));
        below.allowed |= self.binds_fixture(binding);
        self.body(block, &below, false);
        from + statement.len()
    }

    fn arms(&mut self, scrutinee: &[Tree], trees: &[Tree], place: &Place) {
        let fixture = self.names.is_call_of(scrutinee, &self.config.fixtures);
        for (pattern, value) in match_arms(trees) {
            // Every alternative the arm takes must be the fixture's absence.
            let none = pattern
                .split(|tree| tree.is_punct('|'))
                .filter(|alternative| !alternative.is_empty())
                .all(|alternative| match alternative.last() {
                    Some(Tree::Ident(word, _)) => word == "None",
                    Some(Tree::Group('(', inner, _)) => {
                        inner.last().and_then(Tree::ident) == Some("None")
                    }
                    _ => false,
                });
            let mut below = place.clone();
            below.guard = format!(
                "in the `{}` arm of `match {}`",
                quote(pattern),
                quote(scrutinee)
            );
            below.allowed |= fixture && none;
            self.body(value, &below, false);
        }
    }

    /// Finds the test functions among `trees`, in the inline modules `within`.
    fn items(&mut self, trees: &[Tree], within: &[&str]) {
        let (mut test, mut panics) = (false, false);
        let mut index = 0;
        while let Some(tree) = trees.get(index) {
            index += 1;
            match tree {
                Tree::Punct('#', _) => {
                    let Some(attribute) = trees.get(index).and_then(|tree| tree.group('[')) else {
                        continue;
                    };
                    index += 1;
                    let name = attribute.iter().rev().find_map(Tree::ident);
                    test |= matches!(name, Some("test" | "rstest" | "test_case"));
                    panics |= attribute.first().and_then(Tree::ident) == Some("should_panic");
                }
                Tree::Ident(word, _) if word == "fn" && test => {
                    let name = trees.get(index).and_then(Tree::ident).unwrap_or("_");
                    let Some(open) = brace(trees, index) else {
                        continue;
                    };
                    if let Some(body) = trees.get(open).and_then(|tree| tree.group('{'))
                        && !panics
                    {
                        self.test = [within, &[name]].concat().join("::");
                        let place = Place {
                            guard: "unconditionally".to_owned(),
                            allowed: false,
                            blocking: false,
                            okayed: false,
                        };
                        self.body(body, &place, true);
                    }
                    (test, panics) = (false, false);
                    index = open + 1;
                }
                Tree::Ident(word, _) if word == "mod" => {
                    let name = trees.get(index).and_then(Tree::ident).unwrap_or("_");
                    if let Some(inner) = trees.get(index + 1).and_then(|tree| tree.group('{')) {
                        self.items(inner, &[within, &[name]].concat());
                        index += 2;
                    }
                    (test, panics) = (false, false);
                }
                Tree::Group(_, inner, _) => self.items(inner, within),
                Tree::Punct(';', _) => (test, panics) = (false, false),
                _ => {}
            }
        }
    }
}

/// The module path of the file at `path`, its crate's library name first.
fn module(crates: &[Crate], path: &str) -> Vec<String> {
    let package = crates
        .iter()
        .filter(|package| {
            path.strip_prefix(&package.member)
                .is_some_and(|rest| rest.starts_with('/'))
        })
        .max_by_key(|package| package.member.len());
    let (name, within) = match package {
        Some(package) => (
            package
                .lib
                .as_ref()
                .unwrap_or(&package.name)
                .replace('-', "_"),
            path.get(package.member.len() + 1..).unwrap_or(path),
        ),
        None => ("crate".to_owned(), path),
    };
    let within = within.strip_prefix("src/").unwrap_or(within);
    let within = within.strip_suffix(".rs").unwrap_or(within);
    let parts = within
        .split('/')
        .filter(|part| !matches!(*part, "lib" | "main" | "mod"));
    std::iter::once(name)
        .chain(parts.map(str::to_owned))
        .collect()
}

/// The early returns of the tests in `files`, each a path, its module and
/// its source.
fn early_returns(
    files: Vec<(&str, Vec<String>, &str)>,
    config: &TestEarlyReturnConfig,
) -> Vec<Violation> {
    let (paths, files): (Vec<&str>, Vec<(Names, Vec<Tree>)>) = files
        .into_iter()
        .map(|(path, module, source)| {
            let trees = lex::trees(source);
            (path, (Names::read(module, &trees), trees))
        })
        .unzip();
    let gates = derive(&files, config);
    let mut violations = Vec::new();
    for (path, (names, trees)) in paths.into_iter().zip(&files) {
        let mut walk = Walk {
            names,
            config: &gates,
            test: String::new(),
            found: Vec::new(),
            ungated_nones: None,
            bare_nones: false,
        };
        walk.items(trees, &[]);
        violations.extend(walk.found.into_iter().map(|(identity, line)| Violation {
            path: path.to_owned(),
            identity,
            line,
        }));
    }
    identity::number(violations)
}

fn scan(ctx: &Context, config: &TestEarlyReturnConfig) -> Vec<Violation> {
    let files = ctx
        .sources
        .iter()
        .map(|source| {
            let module = module(&ctx.crates, &source.path);
            (source.path.as_str(), module, source.text.as_str())
        })
        .collect();
    early_returns(files, config)
}

fn ratchet(config: &TestEarlyReturnConfig) -> Ratchet<'_> {
    Ratchet {
        rule: RULE,
        owner: &config.owner,
        expires: &config.expires,
        fix: "Assert, fail, or gate the test with a function `[rules.test_early_return]` names",
        no_crossing: config.no_crossing.mode,
        no_new_entries: config.no_new_entries.mode,
        stale_entries: config.stale_entries.mode,
    }
}

impl Rule for TestEarlyReturn {
    fn check(&self, ctx: &Context) -> Vec<Finding> {
        let Some(config) = &ctx.config.rules.test_early_return else {
            return Vec::new();
        };
        let mut findings = ratchet(config).check(ctx, &scan(ctx, config));
        findings.extend(reasons::check(ctx, config));
        findings
    }

    fn tables(&self, config: &RulesConfig) -> Vec<String> {
        config
            .test_early_return
            .iter()
            .map(|_| RULE.to_owned())
            .collect()
    }

    fn base_comparisons(&self, ctx: &Context) -> Vec<String> {
        self.tables(&ctx.config.rules)
            .iter()
            .map(|table| format!("{table}.no_new_entries"))
            .collect()
    }

    fn skipped(&self, ctx: &Context) -> Vec<String> {
        match ctx.base_baseline.identities(RULE) {
            Err(skip) => self
                .base_comparisons(ctx)
                .iter()
                .map(|behaviour| skip.message(&format!("{behaviour} skipped")))
                .collect(),
            Ok(_) => Vec::new(),
        }
    }

    fn baseline_rule(&self) -> Option<&'static str> {
        Some(RULE)
    }

    fn update_baseline(&self, ctx: &Context, baseline: &mut Baseline) -> Vec<NotAdded> {
        if let Some(config) = &ctx.config.rules.test_early_return {
            ratchet(config).update_baseline(ctx, &scan(ctx, config), baseline);
        }
        Vec::new()
    }
}

#[cfg(test)]
mod tests;

/// Whether the `|` at `at` ends a closure's parameters. A `|` opens them where
/// no operand precedes it, and the next one closes them; any other is the
/// operator. Each `;` starts the pairing again.
fn closes_closure(trees: &[Tree], at: usize) -> bool {
    let mut parameters = false;
    // Where the last `|` that is an operator stands: the `|` after it is the
    // second half of `||`.
    let mut operator = None;
    for (index, tree) in trees.iter().enumerate().take(at + 1) {
        if tree.is_punct(';') {
            parameters = false;
            continue;
        }
        if !tree.is_punct('|') {
            continue;
        }
        if parameters {
            if index == at {
                return true;
            }
            parameters = false;
            continue;
        }
        let previous = index.checked_sub(1);
        parameters = match previous.and_then(|previous| trees.get(previous)) {
            None => true,
            Some(Tree::Ident(word, _)) => {
                matches!(word.as_str(), "async" | "move" | "return" | "in" | "break")
            }
            Some(Tree::Punct(punct, _)) => *punct != '?' && previous != operator,
            Some(_) => false,
        };
        if !parameters {
            operator = Some(index);
        }
    }
    false
}
