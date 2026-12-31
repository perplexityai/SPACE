//! The rule over temporary workspaces: a stand-in for the repository, whose
//! sources only need to parse.

use std::{collections::BTreeMap, fs};

use tempfile::TempDir;

use super::{Allowlist, MustFinish};
use crate::{
    config::{BaseArchitecture, Mode},
    context::Context,
    renames::Renames,
    rules::Rule,
};

const TABLE: &str = "[rules.must_finish]\n\
                     guarded_calls = { mode = \"required\" }\n\
                     drop_sweeps = { mode = \"required\" }\n\
                     stale_entries = { mode = \"required\" }\n\
                     no_new_entries = { mode = \"required\" }\n\
                     [rules.crate_names]\nbanned_tokens = [\"common\"]\nallow = []\n\
                     [rules.crate_names.no_new]\nmode = \"advisory\"\n\
                     [rules.crate_names.stale_entries]\nmode = \"advisory\"\n\
                     [rules.crate_names.policy_changed]\nmode = \"advisory\"\n";

const UNGUARDED: &str = "pub struct Device;\n\
                         impl Device {\n    pub async fn stop(self) {}\n}\n";

/// A workspace of one crate, `a`, with `source` as its `src/lib.rs`.
fn workspace(source: &str, files: &[(&str, &str)]) -> TempDir {
    let dir = tempfile::tempdir().expect("create a temporary workspace");
    let mut all = BTreeMap::from([
        ("Cargo.toml", "[workspace]\nmembers = [\"a\"]\n"),
        ("a/Cargo.toml", "[package]\nname = \"a\"\n"),
        ("a/src/lib.rs", source),
        ("ARCHITECTURE.toml", TABLE),
        ("architecture-baseline.toml", ""),
    ]);
    all.extend(files.iter().copied());
    for (path, contents) in all {
        let path = dir.path().join(path);
        fs::create_dir_all(path.parent().expect("a parent directory")).expect("create it");
        fs::write(path, contents).expect("write a workspace file");
    }
    dir
}

fn load(dir: &TempDir) -> Context {
    Context::load(dir.path()).expect("the workspace loads")
}

/// Each finding as its behaviour and the function or policy it is about.
fn found(ctx: &Context) -> Vec<String> {
    MustFinish
        .check(ctx)
        .into_iter()
        .map(|finding| {
            assert_eq!(finding.mode, Mode::Required);
            let name = finding
                .detail
                .split('`')
                .nth(1)
                .map(str::to_owned)
                .unwrap_or_default();
            format!("{} {name}", finding.behaviour).trim().to_owned()
        })
        .collect()
}

fn entry(file: &str, function: &str) -> String {
    format!(
        "[[allow]]\nfile = \"{file}\"\nfunction = \"{function}\"\nline = 999\ncrate = \"a\"\n\
         resource = \"a device\"\nowner = \"a\"\nfix_by = \"2027-01-01\"\n"
    )
}

#[test]
fn the_future_a_call_returns_has_to_hold_the_guard() {
    let source = r#"
pub struct Device { guard: MustFinish<Held> }
pub struct Bare;
impl Future for Bare {}
pub struct Armed { guard: MustFinish<Held> }
impl Future for Armed {}

impl Device {
    // The guard in `self` does not count: the call can let it go.
    pub async fn asynchronous(self) {}
    pub fn opaque(self) -> impl Future<Output = ()> {}
    pub fn boxed(self) -> BoxFuture<'static, ()> {}
    pub fn dynamic(self) -> Pin<Box<dyn Future<Output = ()>>> {}
    pub fn named(self) -> Result<Bare, ()> {}
    pub async fn made() -> Result<Self, ()> {}

    pub fn guarded(self) -> Guarded<impl Future<Output = ()>, Held> {}
    pub fn guarded_start() -> Result<Guarded<Bare, Held>, ()> {}
    pub fn armed(self) -> Armed {}
    pub fn plain(self) -> u32 {}
    pub async fn borrows(&self) {}
    pub async fn pinned(self: Pin<&mut Self>) {}
    async fn private(self) {}
    pub(crate) async fn crate_only(self) {}
    #[cfg(test)]
    pub async fn test_only(self) {}
}

pub trait Stop {
    fn declared(self) -> impl Future<Output = ()> + Send;
}

impl Stop for Bare {
    // Judged once, where the trait declares it.
    async fn declared(self) {}
}

#[cfg(test)]
mod tests {
    impl super::Device {
        pub async fn helper(self) {}
    }
}

drop_sweep! { policy: Held, test: held, dropped_exit: 1, case: |cancel| {} }
"#;
    let dir = workspace(source, &[]);
    let expected: Vec<String> = [
        "Device::asynchronous",
        "Device::boxed",
        "Device::dynamic",
        "Device::made",
        "Device::named",
        "Device::opaque",
        "Stop::declared",
    ]
    .iter()
    .map(|function| format!("guarded_calls {function}"))
    .collect();
    assert_eq!(found(&load(&dir)), expected);
}

#[test]
fn each_hit_needs_its_own_entry_and_each_entry_its_hit() {
    let list = entry("a/src/lib.rs", "Device::stop");
    // Listed, whatever line the entry records.
    let dir = workspace(UNGUARDED, &[("must-finish-allowlist.toml", &list)]);
    assert_eq!(found(&load(&dir)), Vec::<String>::new());

    // A second call of the same name is new.
    let twice =
        format!("{UNGUARDED}#[cfg(unix)]\nimpl Device {{ pub async fn stop(self) {{}} }}\n");
    let dir = workspace(&twice, &[("must-finish-allowlist.toml", &list)]);
    assert_eq!(found(&load(&dir)), ["guarded_calls Device::stop"]);

    // Guarded, so the entry has nothing left to allow.
    let fixed = "pub struct Device;\nimpl Device {\n    pub fn stop(self) {}\n}\n";
    let dir = workspace(fixed, &[("must-finish-allowlist.toml", &list)]);
    assert_eq!(found(&load(&dir)), ["stale_entries Device::stop"]);
}

#[test]
fn the_list_cannot_grow_once_the_base_branch_has_the_rule() {
    let list = entry("a/src/lib.rs", "Device::stop");
    let dir = workspace(UNGUARDED, &[("must-finish-allowlist.toml", &list)]);
    let base = |architecture: &str, allowlist: &str| {
        let written = workspace("", &[("base.toml", architecture), ("list.toml", allowlist)]);
        let mut ctx = load(&dir);
        ctx.base_architecture =
            BaseArchitecture::load(&written.path().join("base.toml")).expect("base architecture");
        ctx.base_allowlist =
            Some(Allowlist::load(&written.path().join("list.toml")).expect("base list"));
        ctx
    };

    assert_eq!(found(&base(TABLE, "")), ["no_new_entries Device::stop"]);
    assert_eq!(found(&base(TABLE, &list)), Vec::<String>::new());
    // The pull request that adds the rule makes the list.
    assert_eq!(found(&base("", "")), Vec::<String>::new());

    // A renamed file keeps its entry.
    let mut ctx = base(TABLE, &entry("a/src/old.rs", "Device::stop"));
    assert_eq!(found(&ctx), ["no_new_entries Device::stop"]);
    ctx.renames = Some(Renames::parse(b"R100\0a/src/old.rs\0a/src/lib.rs\0").expect("renames"));
    assert_eq!(found(&ctx), Vec::<String>::new());

    let mut ctx = base(TABLE, "");
    ctx.config.rules.must_finish = None;
    assert_eq!(found(&ctx), ["policy_changed"]);
}

#[test]
fn each_policy_needs_a_drop_sweep() {
    let source = "pub struct Device;\nimpl Device {\n    pub fn stop(self) -> \
                  Guarded<impl Future<Output = ()>, crate::Stands> {}\n}\n";
    let dir = workspace(source, &[]);
    assert_eq!(found(&load(&dir)), ["drop_sweeps"]);

    let sweep = "drop_sweep! { policy: crate::Stands, test: stop, dropped_exit: 75, \
                 case: |cancel| {} }\n";
    let dir = workspace(source, &[("a/tests/sweep.rs", sweep)]);
    assert_eq!(found(&load(&dir)), Vec::<String>::new());
}

#[test]
fn free_functions_are_judged_only_in_the_listed_directories() {
    let source = r#"
pub struct Armed { guard: MustFinish<Held> }
impl Future for Armed {}
pub async fn start() {}
pub fn opaque() -> impl Future<Output = ()> {}
pub mod inner {
    pub fn boxed() -> BoxFuture<'static, ()> {}
}
pub fn guarded() -> Guarded<impl Future<Output = ()>, Held> {}
pub fn armed() -> Armed {}
pub fn plain() -> u32 {}
async fn private() {}
pub(crate) async fn crate_only() {}
#[cfg(test)]
pub async fn test_only() {}

drop_sweep! { policy: Held, test: held, dropped_exit: 1, case: |cancel| {} }
"#;
    let judged = |dirs: &str| {
        let table = TABLE.replacen('\n', &format!("\nfree_calls_in = [{dirs}]\n"), 1);
        let dir = workspace(source, &[("ARCHITECTURE.toml", table.as_str())]);
        found(&load(&dir))
    };
    let all = [
        "guarded_calls inner::boxed",
        "guarded_calls opaque",
        "guarded_calls start",
    ];
    assert_eq!(judged("\"a\""), all);
    // A directory is not a name's prefix.
    assert_eq!(judged("\"\", \"ab\""), Vec::<String>::new());
    assert_eq!(judged(""), Vec::<String>::new());
}

#[test]
fn a_listed_directory_stays_listed() {
    let with = |dirs: &str| TABLE.replacen('\n', &format!("\nfree_calls_in = [{dirs}]\n"), 1);
    let kept = |base: &str, now: &str| {
        let dir = workspace("", &[("ARCHITECTURE.toml", with(now).as_str())]);
        let written = workspace("", &[("base.toml", with(base).as_str())]);
        let mut ctx = load(&dir);
        ctx.base_architecture =
            BaseArchitecture::load(&written.path().join("base.toml")).expect("base architecture");
        found(&ctx)
    };

    assert_eq!(kept("\"x/y\"", "\"x/y\", \"z\""), Vec::<String>::new());
    // A wider directory covers it.
    assert_eq!(kept("\"x/y\"", "\"x\""), Vec::<String>::new());
    assert_eq!(kept("\"x\"", "\"x/y\""), ["policy_changed x"]);
    assert_eq!(kept("\"x/y\"", ""), ["policy_changed x/y"]);
}
