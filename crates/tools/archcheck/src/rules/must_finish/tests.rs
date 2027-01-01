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
                     caller_drops = { mode = \"required\" }\n\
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
fn a_call_that_only_returns_self_is_judged_only_in_the_listed_directories() {
    let source = r#"
pub struct Device;
impl Device {
    pub async fn connect() -> Result<Self, ()> {}
    pub async fn close(self) {}
}
pub trait Open {
    fn open() -> impl Future<Output = Self>;
}
"#;
    let judged = |dirs: &str| {
        let table = TABLE.replacen('\n', &format!("\nfree_calls_in = [{dirs}]\n"), 1);
        let dir = workspace(source, &[("ARCHITECTURE.toml", table.as_str())]);
        found(&load(&dir))
    };
    assert_eq!(judged(""), ["guarded_calls Device::close"]);
    let inside = [
        "guarded_calls Device::close",
        "guarded_calls Device::connect",
        "guarded_calls Open::open",
    ];
    assert_eq!(judged("\"a\""), inside);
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

/// Each caller finding as the function, what it calls and what it does.
fn dropped(dir: &TempDir) -> Vec<String> {
    let mut dropped: Vec<String> = MustFinish
        .check(&load(dir))
        .into_iter()
        .filter(|finding| finding.behaviour.ends_with("caller_drops"))
        .map(|finding| {
            let (_, rest) = finding.detail.split_once('`').expect("a callee");
            let (callee, rest) = rest.split_once("` is called in ").expect("a caller");
            let (function, rest) = rest.split_once(" and its future is ").expect("why");
            let (why, _) = rest.split_once(": a drop").expect("why ends");
            format!("{function}: {callee} {why}")
        })
        .collect();
    dropped.sort();
    dropped
}

const STOP: &str = "pub fn stop() -> Guarded<impl Future<Output = ()>, Fail> {}\n\
                    drop_sweep! { policy: Fail, test: held, dropped_exit: 1, case: |c| {} }\n";

#[test]
fn a_future_that_must_finish_is_not_made_where_it_can_be_dropped() {
    let callers = r#"
pub async fn in_timeout() {
    let _ = tokio::time::timeout(LIMIT, stop()).await;
}
pub async fn bound_then_timeout() {
    let call = stop();
    let _ = tokio::time::timeout(LIMIT, call).await;
}
pub async fn in_select() {
    tokio::select! {
        () = stop() => {}
        () = tokio::task::yield_now() => {}
    }
}
pub fn let_go() {
    drop(stop());
}
pub async fn never_awaited() {
    let _call = stop();
}
pub async fn wrapped() {
    let _ = tokio::time::timeout(LIMIT, async { stop().await }).await;
}
pub async fn borrowed_and_left() {
    let mut call = pin!(stop());
    let _ = tokio::time::timeout(LIMIT, &mut call).await;
}
async fn limited<F>(future: F)
where
    F: Future,
{
    let _ = tokio::time::timeout(LIMIT, future).await;
}
pub async fn in_a_wrapper_with_a_limit() {
    limited(async { stop().await }).await;
}
pub fn stored() -> Held {
    Held { call: stop() }
}
// The rule follows calls: a value that arrives as a parameter is not one.
pub async fn unseen_parameter(named: Named) {
    let _ = tokio::time::timeout(LIMIT, named).await;
}
"#;
    let dir = workspace(&format!("{STOP}{callers}"), &[]);
    assert_eq!(
        dropped(&dir),
        [
            "borrowed_and_left: stop given to a timeout",
            "bound_then_timeout: stop given to a timeout",
            "in_a_wrapper_with_a_limit: stop wrapped in an async block that is handed on",
            "in_select: stop polled in a select!",
            "in_timeout: stop given to a timeout",
            "let_go: stop dropped without being awaited",
            "never_awaited: stop dropped without being awaited",
            "stored: stop stored in a struct",
            "wrapped: stop given to a timeout",
        ]
    );
}

#[test]
fn a_call_that_runs_to_its_end_is_quiet() {
    let callers = r#"
pub async fn awaited() {
    stop().await;
    let call = stop();
    call.await;
}
pub async fn spawned_and_awaited() {
    let task = tokio::spawn(stop());
    let _ = tokio::time::timeout(LIMIT, task).await;
    tokio::spawn(async move { stop().await }).await;
}
pub fn returned() -> Guarded<impl Future<Output = ()>, Fail> {
    stop()
}
pub async fn joined_then_output_dropped() {
    let call = async { stop().await };
    let (output,) = tokio::join!(call);
    let file = output.unwrap();
    drop(file);
}
pub async fn borrowed_then_awaited() {
    let mut call = pin!(stop());
    let _ = tokio::time::timeout(LIMIT, &mut call).await;
    call.await;
}
async fn phase<F: Future>(future: F) {
    async move { future.await }.instrument(span()).await;
}
pub async fn in_a_wrapper_that_awaits() {
    phase(async { stop().await }).await;
}
fn run<F: Future>(future: F) -> F::Output {
    runtime().block_on(future)
}
pub fn on_a_runtime() {
    run(async { stop().await });
}
"#;
    let dir = workspace(&format!("{STOP}{callers}"), &[]);
    assert_eq!(dropped(&dir), Vec::<String>::new());
}

#[test]
fn a_method_call_counts_only_when_its_receiver_is_declared() {
    let source = r#"
pub struct Device;
impl Device {
    pub async fn stop(self) {}
    pub async fn open() -> Result<Self, ()> {}
    async fn own(self) {
        drop(self.stop());
    }
}
pub struct Holder { device: Arc<Device> }
pub struct Other;
impl Other {
    async fn stop(self) {}
}
pub async fn parameter(device: Device) {
    let _ = timeout(LIMIT, device.stop()).await;
}
pub async fn field(holder: Holder) {
    let _ = timeout(LIMIT, holder.device.stop()).await;
}
pub async fn returned() {
    let device = Device::open().await.unwrap();
    let _ = timeout(LIMIT, device.stop()).await;
}
pub async fn another_type(other: Other) {
    let _ = timeout(LIMIT, other.stop()).await;
}
// Not seen: nothing declares what `next` gives.
pub async fn unknown_receiver(devices: Devices) {
    let _ = timeout(LIMIT, devices.next().stop()).await;
}
"#;
    let list = entry("a/src/lib.rs", "Device::stop");
    let dir = workspace(source, &[("must-finish-allowlist.toml", &list)]);
    assert_eq!(
        dropped(&dir),
        [
            "Device::own: Device::stop dropped without being awaited",
            "field: Device::stop given to a timeout",
            "parameter: Device::stop given to a timeout",
            "returned: Device::stop given to a timeout",
        ]
    );
}

fn old_caller(function: &str, callee: &str) -> String {
    format!(
        "[[unfinished_caller]]\nfile = \"a/src/lib.rs\"\nfunction = \"{function}\"\n\
         callee = \"{callee}\"\nline = 999\nowner = \"a\"\nfix_by = \"2027-01-01\"\n"
    )
}

#[test]
fn a_listed_caller_is_quiet_once_and_stale_when_gone() {
    let source = format!("{STOP}pub fn twice() {{ drop(stop()); drop(stop()); }}\n");
    let list = [old_caller("twice", "stop"), old_caller("gone", "stop")].concat();
    let dir = workspace(&source, &[("must-finish-allowlist.toml", &list)]);
    // One entry allows one call.
    assert_eq!(
        found(&load(&dir)),
        ["caller_drops stop", "stale_entries gone"]
    );
}

#[test]
fn the_listed_callers_cannot_grow_once_the_base_branch_has_the_rule() {
    let source = format!("{STOP}pub fn once() {{ drop(stop()); }}\n");
    let list = old_caller("once", "stop");
    let dir = workspace(&source, &[("must-finish-allowlist.toml", &list)]);
    let mut ctx = load(&dir);
    ctx.base_allowlist = Some(Allowlist::default());
    let base = |table: &str| {
        let written = workspace("", &[("base.toml", table)]);
        BaseArchitecture::load(&written.path().join("base.toml")).expect("base architecture")
    };
    ctx.base_architecture = base(TABLE);
    assert_eq!(found(&ctx), ["no_new_entries once"]);
    // The base branch whose rule does not judge callers has no list yet.
    ctx.base_architecture = base(&TABLE.replace("caller_drops", "unknown"));
    assert_eq!(found(&ctx), Vec::<String>::new());
}

#[test]
fn only_test_code_may_drop_a_future_and_only_with_an_entry() {
    let allowed = |function: &str| {
        format!(
            "[[allow_caller]]\nfile = \"a/src/lib.rs\"\nfunction = \"{function}\"\n\
             callee = \"stop\"\nreason = \"the test drops it\"\n"
        )
    };
    let source = format!(
        "{STOP}pub fn production() {{ drop(stop()); }}\n\
         #[cfg(test)]\nmod tests {{\n    #[test]\n    fn dropped() {{ drop(stop()); }}\n}}\n"
    );
    let list = [
        allowed("production"),
        allowed("tests::dropped"),
        allowed("gone"),
    ]
    .concat();
    let dir = workspace(&source, &[("must-finish-allowlist.toml", &list)]);
    let found = found(&load(&dir));
    assert_eq!(
        found,
        [
            "caller_drops stop",
            "stale_entries production",
            "stale_entries gone",
        ]
    );
}

#[test]
fn the_drops_a_test_makes_on_purpose_cannot_grow_either() {
    let source = format!(
        "{STOP}#[cfg(test)]\nmod tests {{\n    #[test]\n    fn dropped() {{ drop(stop()); }}\n}}\n"
    );
    let list = "[[allow_caller]]\nfile = \"a/src/lib.rs\"\nfunction = \"tests::dropped\"\n\
                callee = \"stop\"\nreason = \"the test drops it\"\n";
    let dir = workspace(&source, &[("must-finish-allowlist.toml", list)]);
    let mut ctx = load(&dir);
    let base = |table: &str| {
        let written = workspace("", &[("base.toml", table)]);
        BaseArchitecture::load(&written.path().join("base.toml")).expect("base architecture")
    };
    ctx.base_architecture = base(TABLE);
    // An entry the base branch lacks fails.
    ctx.base_allowlist = Some(Allowlist::default());
    assert_eq!(found(&ctx), ["no_new_entries tests::dropped"]);
    // An entry the base branch has passes.
    ctx.base_allowlist = Some(ctx.allowlist.clone());
    assert_eq!(found(&ctx), Vec::<String>::new());
    // The change that brings the rule seeds the list.
    ctx.base_allowlist = Some(Allowlist::default());
    ctx.base_architecture = base(&TABLE.replace("caller_drops", "unknown"));
    assert_eq!(found(&ctx), Vec::<String>::new());
}

fn unseen_call(function: &str) -> String {
    format!(
        "[[unseen_call]]\nfile = \"a/src/lib.rs\"\nfunction = \"{function}\"\n\
         callee = \"Device::stop\"\n"
    )
}

/// `hidden` calls through a loop binding, whose type the rule cannot tell.
const UNSEEN: &str = "\
pub struct Device;
impl Device { pub async fn stop(self) {} }
pub async fn hidden(all: Vec<Device>) { for device in all { device.stop().await } }
pub async fn seen(device: Device) { device.stop().await }
#[cfg(test)]
mod tests {
    #[test]
    fn hidden() { for device in all() { block_on(device.stop()) } }
}
";

#[test]
fn an_unseen_call_is_listed_once_and_stale_when_seen_or_gone() {
    let list = [
        entry("a/src/lib.rs", "Device::stop"),
        unseen_call("hidden"),
        unseen_call("hidden"),
        unseen_call("seen"),
        unseen_call("gone"),
        unseen_call("tests::hidden"),
    ]
    .concat();
    let dir = workspace(UNSEEN, &[("must-finish-allowlist.toml", &list)]);
    assert_eq!(
        found(&load(&dir)),
        [
            "stale_entries hidden",
            "stale_entries seen",
            "stale_entries gone",
            "stale_entries tests::hidden",
        ]
    );
}

#[test]
fn the_unseen_calls_cannot_grow_once_the_base_branch_has_the_rule() {
    let list = [entry("a/src/lib.rs", "Device::stop"), unseen_call("hidden")].concat();
    let dir = workspace(UNSEEN, &[("must-finish-allowlist.toml", &list)]);
    let mut ctx = load(&dir);
    let base = |table: &str| {
        let written = workspace("", &[("base.toml", table)]);
        BaseArchitecture::load(&written.path().join("base.toml")).expect("base architecture")
    };
    ctx.base_architecture = base(TABLE);
    let mut without = ctx.allowlist.clone();
    without.unseen_call.clear();
    ctx.base_allowlist = Some(without.clone());
    assert_eq!(found(&ctx), ["no_new_entries hidden"]);
    ctx.base_allowlist = Some(ctx.allowlist.clone());
    assert_eq!(found(&ctx), Vec::<String>::new());
    // The change that brings the rule makes the list.
    ctx.base_allowlist = Some(Allowlist::default());
    ctx.base_architecture = base("");
    assert_eq!(found(&ctx), Vec::<String>::new());
}

#[test]
fn each_binding_tail_and_aggregate_keeps_its_own_futures() {
    let callers = r#"
pub fn returned() -> Guarded<impl Future<Output = ()>, Fail> {
    let future = stop();
    future
}
pub async fn value_of_a_block() {
    let call = { let future = stop(); future };
    call.await;
}
pub fn block_discarded() {
    { let future = stop(); future };
}
pub async fn shadowed() {
    let _call = stop();
    let _call = stop();
    _call.await;
}
pub async fn shadowed_by_a_value() {
    let call = stop();
    let call = other();
    call.await;
}
pub async fn reassigned() {
    let mut call = stop();
    call = stop();
    call.await;
}
pub fn in_a_tuple() {
    let _pending = (stop(),);
}
pub fn in_an_array() {
    let _pending = [stop()];
}
pub fn repeated() {
    let _pending = [stop(); 1];
}
pub async fn second_of_a_pattern() {
    let (_first, second) = (1, stop());
    second.await;
}
"#;
    let dir = workspace(&format!("{STOP}{callers}"), &[]);
    let dropped = dropped(&dir);
    assert_eq!(
        dropped,
        [
            "block_discarded: stop dropped without being awaited",
            "in_a_tuple: stop dropped without being awaited",
            "in_an_array: stop dropped without being awaited",
            "reassigned: stop dropped without being awaited",
            "repeated: stop dropped without being awaited",
            "shadowed: stop dropped without being awaited",
            "shadowed_by_a_value: stop dropped without being awaited",
        ]
    );
}

#[test]
fn a_call_or_type_is_followed_through_another_name_and_a_fallback() {
    let callers = r#"
use crate::stop as halt;
use crate::device::Device as Dev;
pub mod device {
    pub struct Device;
    impl Device {
        pub fn close(self) -> Guarded<impl Future<Output = ()>, Fail> {}
    }
}
pub fn aliased_call() {
    drop(halt());
}
pub fn aliased_type(device: Dev) {
    drop(device.close());
}
pub async fn in_a_fallback() {
    tokio::select! {
        _ = pending(), if false => {}
        else => { drop(stop()); }
    }
}
"#;
    let dir = workspace(&format!("{STOP}{callers}"), &[]);
    assert_eq!(
        dropped(&dir),
        [
            "aliased_call: stop dropped without being awaited",
            "aliased_type: Device::close dropped without being awaited",
            "in_a_fallback: stop dropped without being awaited",
        ]
    );
}

#[test]
fn only_a_cfg_that_requires_test_hides_a_call() {
    let source = r#"
pub struct Device;
impl Device {
    #[cfg(all(any(unix, test), target_pointer_width = "64"))]
    pub async fn either(self) {}
    #[cfg(any(test, feature = "x"))]
    pub async fn featured(self) {}
    #[cfg(not(test))]
    pub async fn production(self) {}
    #[cfg(all(unix, any(test)))]
    pub async fn nested(self) {}
    #[cfg(any(all(test, unix), test))]
    pub async fn every_arm(self) {}
}
"#;
    let dir = workspace(source, &[]);
    assert_eq!(
        found(&load(&dir)),
        [
            "guarded_calls Device::either",
            "guarded_calls Device::featured",
            "guarded_calls Device::production",
        ]
    );
}

#[cfg(unix)]
#[test]
fn a_symlinked_directory_is_not_read_twice() {
    let case = "pub fn let_go() { drop(crate::stop()); }\n";
    let dir = workspace(STOP, &[("a/src/nested/case.rs", case)]);
    std::os::unix::fs::symlink("nested", dir.path().join("a/src/alias")).expect("link");
    assert_eq!(
        dropped(&dir),
        ["let_go: stop dropped without being awaited"]
    );
}

#[test]
fn a_binding_of_a_mutable_borrow_does_not_give_the_future_away() {
    let callers = r#"
pub async fn lent_then_awaited() {
    let mut call = pin!(stop());
    let handle = call.as_mut();
    let _ = tokio::time::timeout(LIMIT, handle).await;
    call.await;
}
pub async fn lent_twice() {
    let mut call = pin!(stop());
    let first = &mut call;
    let second;
    second = first;
    tokio::select! { () = second => {} }
    call.await;
}
pub async fn lent_and_left() {
    let mut call = pin!(stop());
    let handle = &mut call;
    let _ = tokio::time::timeout(LIMIT, handle).await;
}
"#;
    let dir = workspace(&format!("{STOP}{callers}"), &[]);
    assert_eq!(dropped(&dir), ["lent_and_left: stop given to a timeout"]);
}

#[test]
fn a_nested_modules_import_does_not_replace_the_files_own() {
    let production = "use g::Device;\npub fn let_go(device: Device) { drop(device.stop()); }\n\
                      #[cfg(test)]\nmod tests { use o::Device; }\n";
    let guarded = "pub struct Device;\n\
                   impl Device { pub fn stop(self) -> Guarded<F, Fail> {} }\n\
                   drop_sweep! { policy: Fail, test: held, dropped_exit: 1, case: |c| {} }\n";
    let dir = workspace(
        production,
        &[
            (
                "Cargo.toml",
                "[workspace]\nmembers = [\"a\", \"g\", \"o\"]\n",
            ),
            ("g/Cargo.toml", "[package]\nname = \"g\"\n"),
            ("g/src/lib.rs", guarded),
            ("o/Cargo.toml", "[package]\nname = \"o\"\n"),
            ("o/src/lib.rs", "pub struct Device;\n"),
        ],
    );
    assert_eq!(
        dropped(&dir),
        ["let_go: Device::stop dropped without being awaited"]
    );
}
