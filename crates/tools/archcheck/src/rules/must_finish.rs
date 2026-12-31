//! A call that must not be dropped unfinished returns a guarded future.
//!
//! An async `pub` call that takes `self` by value, or returns `Self`, owns
//! what it was given or what it makes, and a drop of its future stops it
//! partway. Its future has to hold a `MustFinish` from before the first poll:
//! it returns `Guarded<_, Policy>`, or a future of the crate with such a
//! field. A guard in `self` does not count, since a call can let it go on its
//! way, and neither does one made inside an `async fn`, which does not exist
//! before the first poll. Every crate of the workspace is checked. In the
//! directories of `free_calls_in`, each `pub` free function that returns a
//! future needs the same, whatever it takes and returns.
//!
//! The calls that do not do this yet are listed in [`ALLOWLIST_FILE`], which
//! only shrinks.

mod allowlist;
mod callers;
mod resolve;
mod scan;

use std::collections::{BTreeMap, BTreeSet, HashMap};

use allowlist::CallerKey;
pub use allowlist::{ALLOWLIST_FILE, Allowlist, CallerEntry, Entry, UnfinishedCaller, UnseenCall};

use crate::{
    config::{BaseArchitecture, CONFIG_FILE, Mode, MustFinishConfig},
    context::{Context, Crate},
    finding::{Finding, Location},
    rules::Rule,
};

pub struct MustFinish;

impl MustFinish {
    /// The rule's name, as in its finding codes.
    pub const NAME: &'static str = "must_finish";
}

const RULE: &str = MustFinish::NAME;
const GUARDED_CALLS: &str = "guarded_calls";
const CALLER_DROPS: &str = "caller_drops";
const DROP_SWEEPS: &str = "drop_sweeps";
const STALE_ENTRIES: &str = "stale_entries";
const NO_NEW_ENTRIES: &str = "no_new_entries";

/// The file and function path of a call.
type Key = (String, String);

impl Rule for MustFinish {
    fn check(&self, ctx: &Context) -> Vec<Finding> {
        let Some(config) = &ctx.config.rules.must_finish else {
            // Without its table the rule checks nothing, so a table the base
            // branch has stays.
            return match &ctx.base_architecture {
                BaseArchitecture::Loaded(base) if matches!(base.must_finish, Ok(Some(_))) => {
                    vec![finding(
                        Mode::Required,
                        "policy_changed",
                        CONFIG_FILE,
                        1,
                        ": [rules.must_finish] is gone, and the base branch has it.".to_owned(),
                    )]
                }
                _ => Vec::new(),
            };
        };
        let sources = resolve::sources(ctx);
        let parsed: HashMap<&str, &resolve::Source> = sources
            .iter()
            .map(|source| (source.path.as_str(), source))
            .collect();
        let mut findings = Vec::new();
        let mut hits: BTreeMap<Key, Vec<(scan::Hit, &Crate)>> = BTreeMap::new();
        for krate in &ctx.crates {
            let free_calls = config
                .free_calls_in
                .iter()
                .any(|dir| is_under(&krate.member, dir));
            let scanned = scan::scan(ctx, krate, free_calls, &sources, &parsed);
            for (path, error) in scanned.unparsed {
                findings.push(finding(
                    config.guarded_calls.mode,
                    GUARDED_CALLS,
                    &path,
                    1,
                    format!(": cannot be parsed, so its calls are not checked: {error}"),
                ));
            }
            for hit in scanned.hits {
                hits.entry((hit.file.clone(), hit.function.clone()))
                    .or_default()
                    .push((hit, krate));
            }
            for (policy, (path, line)) in scanned.policies {
                if !scanned.sweeps.contains(&policy) {
                    findings.push(finding(
                        config.drop_sweeps.mode,
                        DROP_SWEEPS,
                        &path,
                        line,
                        format!(
                            ": {} guards a call with {policy}, but has no drop sweep for it. Add \
                             a test with pplx_space_must_finish::drop_sweep! {{ policy: \
                             {policy}, .. }}.",
                            krate.name
                        ),
                    ));
                }
            }
        }
        check_allowlist(ctx, config, &hits, &mut findings);
        check_free_calls_in(ctx, config, &mut findings);
        check_callers(ctx, config, &sources, &mut findings);
        check_growth(ctx, config, &mut findings);
        findings
    }

    fn other_skips(&self, ctx: &Context) -> Vec<String> {
        if ctx.config.rules.must_finish.is_some() && ctx.base_allowlist.is_none() {
            vec![format!(
                "{RULE}.{NO_NEW_ENTRIES} skipped (no --base-must-finish given)"
            )]
        } else {
            Vec::new()
        }
    }
}

/// No call of a future that must finish is made so that it can be dropped,
/// but the ones listed: those from before the rule, and those a test makes on
/// purpose.
fn check_callers(
    ctx: &Context,
    config: &MustFinishConfig,
    sources: &[resolve::Source],
    findings: &mut Vec<Finding>,
) {
    let index = resolve::Index::new(ctx, sources);
    let mut allowed: Vec<(&CallerEntry, bool)> = ctx
        .allowlist
        .allow_caller
        .iter()
        .map(|entry| (entry, false))
        .collect();
    let mut unfinished: Vec<(&UnfinishedCaller, bool)> = ctx
        .allowlist
        .unfinished_caller
        .iter()
        .map(|entry| (entry, false))
        .collect();
    let (drops, unseen) = callers::drops(&index, sources, &ctx.allowlist.allow);
    check_unseen(ctx, config, unseen, findings);
    for drop in drops {
        let entry = unfinished.iter_mut().find(|(entry, taken)| {
            !taken
                && entry.file == drop.file
                && entry.function == drop.function
                && entry.callee == drop.callee
        });
        if let Some((_, taken)) = entry {
            *taken = true;
            continue;
        }
        let entry = allowed.iter_mut().find(|(entry, taken)| {
            !taken
                && drop.test_code
                && entry.file == drop.file
                && entry.function == drop.function
                && entry.callee == drop.callee
                && !entry.reason.trim().is_empty()
        });
        if let Some((_, taken)) = entry {
            *taken = true;
            continue;
        }
        findings.push(finding(
            config.caller_drops.mode,
            CALLER_DROPS,
            &drop.file,
            drop.line,
            format!(
                ": `{}` is called in {} and its future is {}: a drop can stop it partway. Await \
                 it where it is called, or in a spawned task that is awaited.",
                drop.callee, drop.function, drop.why
            ),
        ));
    }
    for (entry, taken) in unfinished {
        if !taken {
            findings.push(finding(
                config.stale_entries.mode,
                STALE_ENTRIES,
                &entry.file,
                entry.line,
                format!(
                    ": {ALLOWLIST_FILE} lists `{}` as dropping `{}`, which it no longer does. \
                     Remove the entry.",
                    entry.function, entry.callee
                ),
            ));
        }
    }
    for (entry, taken) in allowed {
        if !taken {
            findings.push(finding(
                config.stale_entries.mode,
                STALE_ENTRIES,
                &entry.file,
                1,
                format!(
                    ": {ALLOWLIST_FILE} allows test code `{}` to drop `{}`, which it does not, or \
                     the entry gives no reason. Remove or correct it.",
                    entry.function, entry.callee
                ),
            ));
        }
    }
}

/// Each listed unseen call still needs a call of its method that the rule
/// does not see in that function.
fn check_unseen(
    ctx: &Context,
    config: &MustFinishConfig,
    mut unseen: callers::Unseen,
    findings: &mut Vec<Finding>,
) {
    for entry in &ctx.allowlist.unseen_call {
        let method = entry
            .callee
            .rsplit_once("::")
            .map_or(entry.callee.as_str(), |(_, method)| method);
        let key = (
            entry.file.clone(),
            entry.function.clone(),
            method.to_owned(),
        );
        match unseen.get_mut(&key) {
            Some(count) if *count > 0 => *count -= 1,
            _ => findings.push(finding(
                config.stale_entries.mode,
                STALE_ENTRIES,
                &entry.file,
                1,
                format!(
                    ": {ALLOWLIST_FILE} lists `{}` as calling `{}` where the rule cannot see it, \
                     and it no longer does. Remove the entry.",
                    entry.function, entry.callee
                ),
            )),
        }
    }
}

/// Whether the directory `path` is `dir` or below it.
fn is_under(path: &str, dir: &str) -> bool {
    path.strip_prefix(dir)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// A directory the base branch has in `free_calls_in` stays in it, or below
/// one that is.
fn check_free_calls_in(ctx: &Context, config: &MustFinishConfig, findings: &mut Vec<Finding>) {
    let BaseArchitecture::Loaded(base) = &ctx.base_architecture else {
        return;
    };
    let Ok(Some(policy)) = &base.must_finish else {
        return;
    };
    for dir in &policy.free_calls_in {
        if !config.free_calls_in.iter().any(|kept| is_under(dir, kept)) {
            findings.push(finding(
                Mode::Required,
                "policy_changed",
                CONFIG_FILE,
                1,
                format!(
                    ": [rules.must_finish] free_calls_in no longer covers `{dir}`, and the base \
                     branch's does."
                ),
            ));
        }
    }
}

/// Each hit needs an entry of its own, and each entry a hit.
fn check_allowlist(
    ctx: &Context,
    config: &MustFinishConfig,
    hits: &BTreeMap<Key, Vec<(scan::Hit, &Crate)>>,
    findings: &mut Vec<Finding>,
) {
    let mut listed: BTreeMap<Key, Vec<&Entry>> = BTreeMap::new();
    for entry in &ctx.allowlist.allow {
        listed.entry(entry.key()).or_default().push(entry);
    }
    for (key, found) in hits {
        let entries = listed.get(key).map_or(0, Vec::len);
        for (hit, krate) in found.iter().skip(entries) {
            findings.push(finding(
                config.guarded_calls.mode,
                GUARDED_CALLS,
                &hit.file,
                hit.line,
                format!(
                    ": `{}` in {} {}, and its future holds no MustFinish: a drop can stop it \
                     partway with nothing said. Return pplx_space_must_finish::Guarded from a \
                     plain fn, so that the guard exists before the first poll. {ALLOWLIST_FILE} \
                     takes no new entries.",
                    hit.function, krate.name, hit.why
                ),
            ));
        }
    }
    for (key, entries) in &listed {
        let found = hits.get(key);
        let count = found.map_or(0, Vec::len);
        for entry in entries.iter().skip(count) {
            findings.push(finding(
                config.stale_entries.mode,
                STALE_ENTRIES,
                &entry.file,
                entry.line,
                format!(
                    ": {ALLOWLIST_FILE} lists `{}`, which has no unguarded call to allow. Remove \
                     the entry.",
                    entry.function
                ),
            ));
        }
        if let Some((_, krate)) = found.and_then(|found| found.first()) {
            for entry in entries.iter().take(count) {
                let problem = if entry.krate != krate.name {
                    Some(format!("crate must be \"{}\"", krate.name))
                } else {
                    entry.problem()
                };
                if let Some(problem) = problem {
                    findings.push(finding(
                        config.stale_entries.mode,
                        STALE_ENTRIES,
                        &entry.file,
                        entry.line,
                        format!(
                            ": the entry of `{}` in {ALLOWLIST_FILE} is wrong: {problem}.",
                            entry.function
                        ),
                    ));
                }
            }
        }
    }
}

/// No entry that the base branch's list lacks, unless the base branch does
/// not have the rule yet: then the list is being made.
fn check_growth(ctx: &Context, config: &MustFinishConfig, findings: &mut Vec<Finding>) {
    let Some(base) = &ctx.base_allowlist else {
        return;
    };
    if let BaseArchitecture::Loaded(architecture) = &ctx.base_architecture
        && matches!(architecture.must_finish, Ok(None))
    {
        return;
    }
    check_caller_growth(ctx, config, base, findings);
    let mut left: BTreeMap<Key, usize> = BTreeMap::new();
    for entry in &base.allow {
        *left.entry(entry.key()).or_default() += 1;
    }
    // A renamed file keeps the entries it had under its old path.
    let mut moved = BTreeSet::new();
    for entry in &ctx.allowlist.allow {
        let old = ctx
            .renames
            .as_ref()
            .and_then(|renames| renames.source(&entry.file));
        let mut key = entry.key();
        if let Some(old) = old {
            key.0 = old.to_owned();
            moved.insert(entry.file.as_str());
        }
        match left.get_mut(&key) {
            Some(count) if *count > 0 => *count -= 1,
            _ => findings.push(finding(
                config.no_new_entries.mode,
                NO_NEW_ENTRIES,
                &entry.file,
                entry.line,
                format!(
                    ": {ALLOWLIST_FILE} gains an entry for `{}`, which the base branch's list \
                     does not have. The list only shrinks: guard the call instead.",
                    entry.function
                ),
            )),
        }
    }
}

/// The lists of callers and of unseen calls only shrink, once the base branch
/// has the rule.
fn check_caller_growth(
    ctx: &Context,
    config: &MustFinishConfig,
    base: &Allowlist,
    findings: &mut Vec<Finding>,
) {
    if let BaseArchitecture::Loaded(architecture) = &ctx.base_architecture
        && matches!(&architecture.must_finish, Ok(Some(policy)) if !policy.caller_drops)
    {
        return;
    }
    let unfinished = ctx.allowlist.unfinished_caller.iter();
    report_new_callers(
        ctx,
        config,
        base.unfinished_caller.iter().map(UnfinishedCaller::key),
        unfinished.map(|entry| (entry.key(), entry.line)),
        "await the call instead",
        findings,
    );
    let allowed = ctx.allowlist.allow_caller.iter();
    report_new_callers(
        ctx,
        config,
        base.allow_caller.iter().map(CallerEntry::key),
        allowed.map(|entry| (entry.key(), 1)),
        "a new test awaits the call",
        findings,
    );
    report_new_callers(
        ctx,
        config,
        base.unseen_call.iter().map(UnseenCall::key),
        ctx.allowlist
            .unseen_call
            .iter()
            .map(|entry| (entry.key(), 1)),
        "write the receiver's type, so that the rule sees the call",
        findings,
    );
}

/// Each entry, given with its line, that the base branch's part lacks. A
/// renamed file keeps the entries it had under its old path.
fn report_new_callers(
    ctx: &Context,
    config: &MustFinishConfig,
    base: impl Iterator<Item = CallerKey>,
    entries: impl Iterator<Item = (CallerKey, usize)>,
    instead: &str,
    findings: &mut Vec<Finding>,
) {
    let mut left: BTreeMap<CallerKey, usize> = BTreeMap::new();
    for key in base {
        *left.entry(key).or_default() += 1;
    }
    for ((file, function, callee), line) in entries {
        let old = ctx
            .renames
            .as_ref()
            .and_then(|renames| renames.source(&file));
        let key = (old.unwrap_or(&file).to_owned(), function.clone(), callee);
        match left.get_mut(&key) {
            Some(count) if *count > 0 => *count -= 1,
            _ => findings.push(finding(
                config.no_new_entries.mode,
                NO_NEW_ENTRIES,
                &file,
                line,
                format!(
                    ": {ALLOWLIST_FILE} gains an entry for `{function}`, which the base \
                     branch's list does not have. The list only shrinks: {instead}."
                ),
            )),
        }
    }
}

fn finding(
    mode: Mode,
    behaviour: &'static str,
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
            line: line.max(1),
        },
    }
}

#[cfg(test)]
mod tests;
