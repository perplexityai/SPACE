//! Every lint suppression says why, and production code gains no new one.
//!
//! `reason` covers each `#[allow]` and `#[expect]` in a member's Rust files,
//! including those under `cfg_attr`, in macro bodies and in code no build
//! compiles, which `clippy::allow_attributes_without_reason` cannot see.
//! `no_crossing` asks each suppression in production code for an entry in
//! `[lint_suppressions]` that names it by file, item and lints. Tests, test
//! support packages and the wrappers of generated code need only the reason.
//! `lints_opt_in` keeps each member under the workspace's lint table and each
//! Bazel Rust target under the macros that apply it.

use crate::{
    baseline::Baseline,
    config::{LintSuppressionsConfig, Mode, RulesConfig},
    context::Context,
    finding::{Finding, Location},
    rules::{
        NotAdded, Rule,
        identity::{self, Ratchet, Violation},
        lex::{self, Tree},
    },
};

pub struct LintSuppressions;

impl LintSuppressions {
    /// The rule's name, as in its finding codes and baseline table.
    pub const NAME: &'static str = "lint_suppressions";
}

const RULE: &str = LintSuppressions::NAME;

/// One `allow` or `expect`.
struct Suppression {
    line: usize,
    identity: String,
    reasoned: bool,
    /// In test code or a wrapper of generated code.
    exempt: bool,
}

/// The items a file declares lints around.
const ITEMS: &[&str] = &[
    "fn",
    "mod",
    "struct",
    "enum",
    "trait",
    "union",
    "type",
    "const",
    "static",
    "impl",
    "macro_rules",
];

/// Words before an item's name that are not it.
const MODIFIERS: &[&str] = &["pub", "unsafe", "async", "extern", "crate", "mut", "ref"];

/// Whether `trees` include generated code: `include_proto!` or a file from
/// `OUT_DIR`.
fn generated(trees: &[Tree]) -> bool {
    trees.iter().any(|tree| match tree {
        Tree::Ident(name, _) => name == "include_proto",
        Tree::Str(text, _, _) => text == "OUT_DIR",
        Tree::Group(_, inner, _) => generated(inner),
        _ => false,
    })
}

/// Whether `trees` declare an item someone wrote by hand.
fn handwritten(trees: &[Tree]) -> bool {
    const WRITTEN: &[&str] = &[
        "fn",
        "struct",
        "enum",
        "trait",
        "union",
        "type",
        "impl",
        "macro_rules",
    ];
    trees.iter().any(|tree| match tree {
        Tree::Ident(word, _) => WRITTEN.contains(&word.as_str()),
        Tree::Group(_, inner, _) => handwritten(inner),
        _ => false,
    })
}

/// Whether `trees` wrap generated code: they include it themselves, or hold
/// nothing but the modules that do.
fn wrapper(trees: &[Tree]) -> bool {
    fn includes(trees: &[Tree]) -> bool {
        trees.iter().any(|tree| match tree {
            Tree::Group('{', _, _) => false,
            Tree::Group(_, inner, _) => includes(inner),
            tree => generated(std::slice::from_ref(tree)),
        })
    }
    includes(trees) || (generated(trees) && !handwritten(trees))
}

/// The name of the item the attributes before `rest` are on.
fn target(rest: &[Tree]) -> String {
    let mut first = None;
    let mut index = 0;
    while let Some(tree) = rest.get(index) {
        index += 1;
        match tree {
            Tree::Punct('#', _) => {
                index += usize::from(
                    rest.get(index)
                        .is_some_and(|next| next.group('[').is_some()),
                );
            }
            Tree::Ident(word, _) if ITEMS.contains(&word.as_str()) => {
                return item_name(word, rest.get(index..).unwrap_or_default());
            }
            Tree::Ident(word, _) if !MODIFIERS.contains(&word.as_str()) => {
                first.get_or_insert(word.as_str());
            }
            Tree::Group('{', _, _) | Tree::Punct(';' | ',', _) => break,
            _ => {}
        }
    }
    first.unwrap_or("_").to_owned()
}

/// An item's name, from the trees after its keyword.
fn item_name(keyword: &str, rest: &[Tree]) -> String {
    if keyword == "impl" {
        let words: Vec<&str> = rest
            .iter()
            .take_while(|tree| tree.group('{').is_none())
            .filter_map(Tree::ident)
            .collect();
        return format!("impl {}", words.join(" "));
    }
    let name = rest
        .iter()
        .filter_map(Tree::ident)
        .find(|word| !MODIFIERS.contains(word) && *word != "fn");
    name.unwrap_or("_").to_owned()
}

/// Whether the attribute marks test code.
fn is_test_attribute(attribute: &[Tree]) -> bool {
    match attribute {
        [only] => only.ident() == Some("test"),
        [cfg, group] if cfg.ident() == Some("cfg") => group.group('(').is_some_and(only_in_tests),
        _ => attribute.iter().rev().find_map(Tree::ident) == Some("test"),
    }
}

/// Whether one of the attributes at the start of `rest` marks test code.
fn followed_by_test(mut rest: &[Tree]) -> bool {
    while let [hash, group, after @ ..] = rest
        && hash.is_punct('#')
        && let Some(attribute) = group.group('[')
    {
        if is_test_attribute(attribute) {
            return true;
        }
        rest = after;
    }
    false
}

/// Whether the keyword at `at` is part of a type, as in `fn()` or `*const u8`,
/// and so declares no item.
fn in_type(trees: &[Tree], at: usize) -> bool {
    match trees.get(at).and_then(Tree::ident) {
        Some("fn") => trees
            .get(at + 1)
            .is_some_and(|next| next.group('(').is_some()),
        Some("const") => at
            .checked_sub(1)
            .and_then(|before| trees.get(before))
            .is_some_and(|before| before.is_punct('*')),
        _ => false,
    }
}

/// Comma-separated parts of an attribute's arguments.
fn arguments(trees: &[Tree]) -> impl Iterator<Item = &[Tree]> {
    trees
        .split(|tree| tree.is_punct(','))
        .filter(|part| !part.is_empty())
}

fn text(trees: &[Tree]) -> String {
    trees
        .iter()
        .map(|tree| match tree {
            Tree::Ident(word, _) => word.clone(),
            Tree::Punct(punct, _) => punct.to_string(),
            _ => String::new(),
        })
        .collect()
}

/// Whether a `cfg` predicate holds only in tests or with a `test-` feature,
/// which only dev-dependencies enable.
fn only_in_tests(predicate: &[Tree]) -> bool {
    match predicate {
        [tree] => tree.ident() == Some("test"),
        [key, equals, Tree::Str(feature, _, _)] => {
            key.ident() == Some("feature") && equals.is_punct('=') && feature.starts_with("test-")
        }
        [combinator, group] => {
            let Some(parts) = group.group('(') else {
                return false;
            };
            match combinator.ident() {
                Some("all") => arguments(parts).any(only_in_tests),
                Some("any") => arguments(parts).all(only_in_tests),
                _ => false,
            }
        }
        _ => false,
    }
}

struct Walk {
    found: Vec<Suppression>,
}

/// Where the walk is.
#[derive(Clone, Default)]
struct Scope {
    path: Vec<String>,
    test: bool,
    generated: bool,
}

impl Walk {
    /// The `allow` or `expect` of one attribute's contents, and those a
    /// `cfg_attr` applies.
    fn attribute(&mut self, attribute: &[Tree], line: usize, on: &str, scope: &Scope) {
        let [name, group] = attribute else {
            return;
        };
        let (Some(name), Some(parts)) = (name.ident(), group.group('(')) else {
            return;
        };
        match name {
            "allow" | "expect" => {
                let mut lints = Vec::new();
                let mut reasoned = false;
                for part in arguments(parts) {
                    match part {
                        [key, equals, Tree::Str(reason, raw, _)]
                            if key.ident() == Some("reason") && equals.is_punct('=') =>
                        {
                            let blank = if *raw {
                                reason.trim().is_empty()
                            } else {
                                lex::unescape(reason).trim().is_empty()
                            };
                            reasoned = !blank;
                        }
                        _ => lints.push(text(part)),
                    }
                }
                lints.sort();
                self.found.push(Suppression {
                    line,
                    identity: format!("{on}: {name}({})", lints.join(", ")),
                    reasoned,
                    exempt: scope.test || scope.generated,
                });
            }
            "cfg_attr" => {
                let mut parts = arguments(parts);
                let mut scope = scope.clone();
                scope.test |= parts.next().is_some_and(only_in_tests);
                for applied in parts {
                    self.attribute(applied, line, on, &scope);
                }
            }
            _ => {}
        }
    }

    fn trees(&mut self, trees: &[Tree], scope: &Scope) {
        let mut scope = scope.clone();
        let inherited = scope.test;
        // Of the item being read: whether it is test code, and its name.
        let mut test_item = false;
        let mut name: Option<String> = None;
        // The `<` still open, whose commas do not end what is read.
        let mut angles = 0_usize;
        let mut index = 0;
        while let Some(tree) = trees.get(index) {
            index += 1;
            match tree {
                Tree::Punct('#', line) => {
                    let inner = trees.get(index).is_some_and(|tree| tree.is_punct('!'));
                    index += usize::from(inner);
                    let Some(attribute) = trees.get(index).and_then(|tree| tree.group('[')) else {
                        continue;
                    };
                    index += 1;
                    let rest = trees.get(index..).unwrap_or_default();
                    let is_test = is_test_attribute(attribute);
                    let mut at = scope.clone();
                    at.test |= test_item;
                    let mut on = scope.path.clone();
                    if inner {
                        scope.test |= is_test;
                        at.test = scope.test;
                        on.push("#!".to_owned());
                    } else {
                        test_item |= is_test || followed_by_test(rest);
                        at.test |= test_item;
                        at.generated |= rest
                            .iter()
                            .find(|tree| tree.group('{').is_some() || tree.is_punct(';'))
                            .and_then(|tree| tree.group('{'))
                            .is_some_and(wrapper);
                        on.push(target(rest));
                    }
                    self.attribute(attribute, *line, &on.join("::"), &at);
                }
                Tree::Ident(word, _)
                    if ITEMS.contains(&word.as_str())
                        && name.is_none()
                        && !in_type(trees, index - 1) =>
                {
                    let rest = trees.get(index..).unwrap_or_default();
                    name = Some(item_name(word, rest));
                }
                Tree::Group(delimiter, inner, _) => {
                    let mut below = scope.clone();
                    below.test |= test_item;
                    if *delimiter == '{' {
                        below.generated |= wrapper(inner);
                        below.path.extend(name.take());
                        test_item = false;
                        scope.test |= inherited;
                    }
                    self.trees(inner, &below);
                }
                Tree::Punct(';', _) => {
                    name = None;
                    test_item = false;
                    angles = 0;
                }
                Tree::Punct('<', _) if closes(trees.get(index..).unwrap_or_default()) => {
                    angles += 1;
                }
                Tree::Punct('>', _) => {
                    match index.checked_sub(2).and_then(|at| trees.get(at)) {
                        // `a < b =>` opened nothing.
                        Some(before) if before.is_punct('=') => angles = 0,
                        Some(before) if before.is_punct('-') => {}
                        _ => angles = angles.saturating_sub(1),
                    }
                }
                // A field, variant or match arm ends at its comma.
                Tree::Punct(',', _) if name.is_none() && angles == 0 => test_item = false,
                _ => {}
            }
        }
    }
}

/// Whether the `<` before `rest` has its `>`, and so opens generic arguments.
/// A less-than or a shift has none before the next match arm, guard,
/// attribute or statement.
fn closes(rest: &[Tree]) -> bool {
    // `a <= b`.
    if rest.first().is_some_and(|tree| tree.is_punct('=')) {
        return false;
    }
    let mut depth = 1_usize;
    let mut before = '<';
    for tree in rest {
        // A match guard: `a < b, c if c > d =>`.
        if tree.ident() == Some("if") {
            return false;
        }
        let punct = match tree {
            Tree::Punct(punct, _) => *punct,
            _ => ' ',
        };
        match punct {
            '<' => depth += 1,
            '>' if before == '=' => return false,
            '>' if before != '-' => {
                depth -= 1;
                if depth == 0 {
                    return true;
                }
            }
            '#' | ';' => return false,
            _ => {}
        }
        before = punct;
    }
    false
}

fn suppressions(source: &str) -> Vec<Suppression> {
    let trees = lex::trees(source);
    let mut walk = Walk { found: Vec::new() };
    let scope = Scope {
        generated: wrapper(&trees),
        ..Scope::default()
    };
    walk.trees(&trees, &scope);
    walk.found
}

/// Every suppression without a reason, and every one production code holds.
fn scan(ctx: &Context, config: &LintSuppressionsConfig) -> (Vec<Violation>, Vec<Violation>) {
    let (mut unreasoned, mut production) = (Vec::new(), Vec::new());
    for source in &ctx.sources {
        let ships = ctx.file(&source.path).is_some() && !config.test_support.is_match(&source.path);
        for found in suppressions(&source.text) {
            let violation = Violation {
                path: source.path.clone(),
                identity: found.identity,
                line: found.line,
            };
            if !found.reasoned {
                unreasoned.push(violation.clone());
            }
            if ships && !found.exempt {
                production.push(violation);
            }
        }
    }
    (unreasoned, identity::number(production))
}

fn ratchet(config: &LintSuppressionsConfig) -> Ratchet<'_> {
    Ratchet {
        rule: RULE,
        owner: &config.owner,
        expires: &config.expires,
        fix: "Fix what the lint reports instead of suppressing it",
        no_crossing: config.no_crossing.mode,
        no_new_entries: config.no_new_entries.mode,
        stale_entries: config.stale_entries.mode,
    }
}

fn finding(
    behaviour: &'static str,
    mode: Mode,
    path: &str,
    line: usize,
    detail: String,
) -> Finding {
    Finding {
        rule: RULE,
        instance: None,
        behaviour,
        path: path.to_owned(),
        detail,
        mode,
        location: Location {
            path: path.to_owned(),
            line,
        },
    }
}

/// Members outside the workspace lint table, and Bazel targets declared with a
/// rule that does not apply it.
/// The calls, such as `raw_test(`, that `load` statements of `build` give one
/// of `rules` under another name.
fn loaded_as(build: &str, rules: &[&str]) -> Vec<String> {
    let code: String = build
        .lines()
        .map(|line| line.split('#').next().unwrap_or_default())
        .flat_map(|line| [line, "\n"])
        .collect();
    code.match_indices("load(")
        .filter(|(at, _)| *at == 0 || code.get(..*at).is_some_and(|head| head.ends_with('\n')))
        .filter_map(|(at, _)| code.get(at..)?.split_once(')'))
        .flat_map(|(statement, _)| statement.split(','))
        .filter_map(|argument| {
            let (alias, name) = argument.split_once('=')?;
            let name = name.trim().trim_matches(['"', '\'']);
            rules
                .iter()
                .any(|rule| rule.strip_suffix('(') == Some(name))
                .then(|| format!("{}(", alias.trim()))
        })
        .collect()
}

fn opt_in(ctx: &Context, mode: Mode) -> Vec<Finding> {
    const RAW: &[&str] = &[
        "rust_library(",
        "rust_binary(",
        "rust_test(",
        "rust_proc_macro(",
        "rust_shared_library(",
        "rust_static_library(",
    ];
    let mut findings = Vec::new();
    for member in &ctx.manifests {
        if !member.workspace_lints {
            findings.push(finding(
                "lints_opt_in",
                mode,
                &member.path,
                1,
                ": add `[lints]` with `workspace = true`, so that the workspace's lints apply."
                    .to_owned(),
            ));
        }
    }
    for build in &ctx.build_files {
        let aliases = loaded_as(&build.text, RAW);
        for (index, line) in build.text.lines().enumerate() {
            if RAW.iter().any(|raw| line.starts_with(raw))
                || aliases.iter().any(|alias| line.starts_with(alias.as_str()))
            {
                findings.push(finding(
                    "lints_opt_in",
                    mode,
                    &build.path,
                    index + 1,
                    ": declare Rust targets with the `space_rust_*` macros of bazel/rust.bzl, which \
                     apply the workspace's lints."
                        .to_owned(),
                ));
            }
        }
    }
    findings
}

impl Rule for LintSuppressions {
    fn check(&self, ctx: &Context) -> Vec<Finding> {
        let Some(config) = &ctx.config.rules.lint_suppressions else {
            return Vec::new();
        };
        let (unreasoned, production) = scan(ctx, config);
        let mut findings: Vec<Finding> = unreasoned
            .iter()
            .map(|violation| {
                finding(
                    "reason",
                    config.reason.mode,
                    &violation.path,
                    violation.line,
                    format!(
                        ": `{}` needs `reason = \"…\"` saying why it is sound.",
                        violation.identity
                    ),
                )
            })
            .collect();
        findings.extend(ratchet(config).check(ctx, &production));
        findings.extend(opt_in(ctx, config.lints_opt_in.mode));
        findings
    }

    fn tables(&self, config: &RulesConfig) -> Vec<String> {
        config
            .lint_suppressions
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
        if let Some(config) = &ctx.config.rules.lint_suppressions {
            ratchet(config).update_baseline(ctx, &scan(ctx, config).1, baseline);
        }
        Vec::new()
    }
}

#[cfg(test)]
mod tests;
