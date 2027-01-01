# archcheck

`archcheck` checks the repository structure rules in
[`ARCHITECTURE.toml`](../../../ARCHITECTURE.toml). Existing violations a rule
tolerates for now are listed in
[`architecture-baseline.toml`](../../../architecture-baseline.toml).

```sh
cargo arch                             # human-readable report
cargo arch --format rdjson             # reviewdog Diagnostic Format, for CI
cargo arch --base-baseline <path>      # also compare with the base branch's baseline
cargo arch --base-architecture <path>  # ... and with its ARCHITECTURE.toml
cargo arch --base-must-finish <path>   # ... and with its must-finish-allowlist.toml
cargo arch --base-baseline <path> --renames <path>  # ... pairing renamed files with their entries
cargo arch --write-baseline            # update the baseline's entries; never adds one
cargo arch --write-baseline=<table>    # update one table's entries, keeping the others
cargo arch --root <path>               # check another checkout
```

Without `--root`, it checks the Cargo workspace containing the current
directory. The workspace members are the ones `cargo metadata --no-deps
--offline` reports, run from the root: the root `Cargo.toml`'s `members`, and
every path dependency inside the workspace, which Cargo makes a member too. If
`cargo metadata` fails, archcheck exits 2. Exit status: 0 without required
findings, 1 with one, 2 for a configuration, usage or I/O error.

## What is checked

- **Production Rust file:** a `.rs` file under `<member>/src/` of a workspace
  member, except `tests.rs`, `*_tests.rs` and
  anything below a `tests/` directory. Symlinks under `src/` are skipped; a
  member directory or `src` that is itself a symlink is followed. Other files
  may have non-UTF-8 names; a `.rs` file may not (exit 2).
- **Code line:** a line that is not blank and does not start with `//` after
  trimming. Lines end at LF or CRLF, as they do for rustc's `//` comments and
  line numbers, so a file with only CR line breaks is one line (`rustfmt
  --check` rejects such files). A leading byte order mark is ignored. Block
  comments and attributes count.

`pattern_ratchet` is a lint: it counts, per production file, the code lines
that mention a name, and ratchets those counts. It has any number of named
instances, each with its own patterns, allowed paths, modes and baseline
table:

```toml
[rules.pattern_ratchet.<instance>]
patterns = ['\bsome_name\b']     # regexes, matched against each code line
include = ["crates/x/src/**"]    # optional: the files checked; all when absent
allow = ["crates/x/src/owner.rs", "crates/x/src/owner/**"]

[rules.pattern_ratchet.<instance>.no_crossing]
mode = "required"
# ...and no_new_entries, no_raised_caps, listed_no_growth and stale_entries
```

It counts mentions, not uses. A code line matches if any pattern matches
anywhere in it, so a string literal, an error message, a log line or a
trailing comment that only names an identifier counts the same as code that
uses it; several matches on one line count once. A name built at run time,
such as with `format!`, does not match, and only production `.rs` files are
read, so text in other files under `src/`, such as SQL loaded with
`include_str!`, is not counted either; moving a match into such a file shows
up as a `stale_entries` finding on the file it left, not a `no_crossing` one.
Nor are files outside workspace members' `src/` read: for example,
`scripts/admin/prune_cluster_artifacts.py` and
`scripts/benchmarks/admin-node-inventory.sql` name `direct_tables`' tables
today, and no behaviour sees them. Use `\b` around a
name so that longer identifiers containing it do not match. Patterns are
case-sensitive unless they use an inline `(?i)` flag. `allow` globs match
repository-relative paths: `*` and `?` stay within one path component and
`**` spans any number. Files they match are never counted.
`include`, when given, takes globs of the same form and limits the instance to
the production files they match, for a name that other crates use for their
own purposes; files outside them are never counted, and an entry for one is
stale. `allow` still exempts files inside that scope. An empty `include` would
check nothing and exits 2; omit it to check every production file. An empty
`allow` is fine.

- `no_crossing`: a file outside the allowed paths and the instance's baseline
  table has a matching line;
- `no_new_entries`: the instance's table has an entry that the base branch's
  copy of that table lacks (a renamed file counts as added, unless
  `--renames` pairs it with its old path; see [Renamed files](#renamed-files)).
  If the base branch has no such instance (with `--base-architecture`, no
  `[rules.pattern_ratchet.<instance>]` in its `ARCHITECTURE.toml`; without
  it, no `[pattern_ratchet.<instance>]` table in its baseline), every entry
  is reported as advisory instead, as the pull request seeding the table. A
  base that configures the instance but has no table for it, as for one with
  no matches, tolerates nothing; so does any base, with a warning, whose
  `[rules.pattern_ratchet]` doesn't parse;
- `no_raised_caps`: an entry's cap is higher than in the base branch's copy
  of the table;
- `listed_no_growth`: a listed file has more matching lines than its cap;
- `stale_entries`: an entry can be lowered or removed, because its file has
  fewer matching lines, none, is now allowed, or no longer exists (or the key
  names no production file).

`no_new_entries` and `no_raised_caps` compare with the base branch's copy of
the baseline, given with `--base-baseline <path>`, so that the baseline is no
way around the allowed paths. Lowered caps and removed entries are silent. If
the copy can't be read, archcheck exits 2. Each instance reads only its own
`[pattern_ratchet.<instance>]` table from that copy, leniently: a table for an
instance that is not configured, such as one this pull request renamed or
removed, is ignored, with a line after the summary (`base baseline has
[pattern_ratchet.<instance>], which is not configured; skipped`) so that the
removal shows in the log; a missing table has no entries, so every entry of the
instance's own table is new, or seeds the table (see `no_new_entries`). If the
instance's table, or `pattern_ratchet` itself, isn't a table of integers, that
instance's two behaviours are skipped with a warning, and the other tables are
still compared. If the copy isn't TOML
at all, one warning line names every comparison skipped. Without
`--base-baseline` (the local default), they are skipped, one line per instance
after the summary line: on stdout for `human`, on stderr for `rdjson`.
An instance's name, `patterns`, `include`, `allow` and modes in
`ARCHITECTURE.toml` are policy, changed only in review: widening `allow` or
narrowing `patterns` loosens the instance, renaming it seeds a new table, and
lowering a mode turns a check off. archcheck does not report such edits for
pattern ratchets yet.

An instance name is lowercase ASCII letters, digits and underscores, starting
with a letter. Adding an instance takes configuration and a baseline table, no
code changes:

1. Add its tables to `ARCHITECTURE.toml`, with a comment saying why.
2. Run `cargo arch --write-baseline=pattern_ratchet.<instance>`. The baseline
   has no table for the instance, so it is left alone, and the command lists
   every file outside the allowed paths that matches today as `not added`,
   followed by those entries as TOML.
3. Add the table to `architecture-baseline.toml` by hand: paste the listed
   entries, or, if no file matches, add an empty `[pattern_ratchet.<instance>]`
   or none at all. Review each entry.
4. Commit both files. The instance's behaviours are required from this pull
   request on. The base branch has no such instance, so the pull request
   seeds the table: `no_new_entries` reports each entry as advisory, whatever
   its mode. After that, a pull request can only remove entries and lower
   caps, short of editing the instance itself, which is policy (see above).

### Renamed files

A file the pull request renames keeps its entry: in every
`[pattern_ratchet.<instance>]` table, an entry whose path the base
branch's copy lacks is compared with the entry of the path it was renamed
from, so moving the entry to the new path is not a new entry, and at or
below the old cap not a raised one. Above it, `no_raised_caps` reports
`<new>: renamed from <old>, with cap raised from <old cap> to <cap> …`.

Only a whole-file rename carries an entry. Moving matching lines into a new
file, or into another listed file, fails: the new file needs a new entry, and
the other file's cap would have to rise. So splitting a listed file means
moving its matches into the allowed paths first.

The renames are git's, given with `--renames <path>`: the output of `git
diff -z --name-status --find-renames <base> HEAD`, which CI passes (see
[In CI](#in-ci)). Only renames (`R` records) count: a copy keeps its source,
and other records, and renames of paths that are not UTF-8, are ignored.
Input that is not that output, such as the same diff without `-z`, output cut
off before its last NUL, or a path in two renames, exits 2, as does
`--renames` without `--base-baseline` or with `--write-baseline`. Without the
flag, a renamed file's entry counts as added.

To check a branch as CI does, before or after committing, compare the base
with the working tree, which includes renames staged with `git mv` (a file
moved without `git mv` or `git add` is untracked, and not seen):

```sh
git show main:architecture-baseline.toml >/tmp/base-baseline.toml
git show main:ARCHITECTURE.toml >/tmp/base-architecture.toml
git diff -z --name-status --find-renames -l20000 main >/tmp/renames
cargo arch --base-baseline /tmp/base-baseline.toml --renames /tmp/renames \
  --base-architecture /tmp/base-architecture.toml
```

Without `--base-architecture`, an instance the base configures but has no
table for reads as a new one, and its entries as seeding the table.

`-l20000` raises git's limit on inexact rename detection from
`diff.renameLimit`; past it, git skips the detection with only a warning on
stderr, and renamed entries count as new.

archcheck does not pair a gone entry with a new one whose cap fits, which
would let an unrelated new file take over a deleted file's entry: git pairs a
deleted file with an added one only when their contents are similar (by
default, half), so a file deleted and an unrelated one added are still a new
entry. A rename git does not detect, such as one that also rewrites most of the
file, is reported as new too.

A renamed file without an entry is reported as a `no_crossing` on its new
path, and an old entry left behind as stale. With `--renames`, the
`no_crossing` finding says so: `It was renamed from <old>: move that entry in
<table> to the new path, at or below <old>'s cap of <cap> in the base
branch's copy.` while the baseline lists the old path, or, once the entry is
gone, as after `--write-baseline`, `It was renamed from <old>: give it an
entry in <table> at or below <old>'s cap of <cap> in the base branch's
copy.` The cap is the one the new entry would be compared with: the new
path's own (`its cap`), if the base copy lists it, or the old path's. A file
that was not renamed gets no rename advice, nor does one renamed from a path
the baseline does not list when the base copy has no cap for it. Without
`--renames`, every `no_crossing` finding ends with `If the file was renamed,
move its entry in <table> to the new path; with --renames, no_new_entries
accepts the moved entry at or below its old cap.`

## Crate names

`crate_names` keeps new crates from getting catch-all names. For each
workspace member, it lowercases the package name and the library target's
name (from `[lib] name`, or Cargo's default from the package name) and splits
them on `-` and `_`. The crate matches if a part of either is in
`banned_tokens`: `common`, `shared`, `util`, `utils`, `helper`, `helpers`,
`misc` and `core`. Only whole parts match, so `pplx-space-common-io`,
`foo_core` and a library named `utils` do, and `database`, `coreutils` and
`encore` don't. An empty token list, or a token that is empty, uppercase or
contains `-` or `_`, can't match anything and exits 2.

`allow` lists exact package names exempt from the rule, such as a
`pplx-space-shared-memory` whose `shared` is not a catch-all. It starts empty.
Its names must be lowercase and listed once, and a name both allowed and in the
baseline exits 2.

The baseline's `[crate_names]` table maps each tolerated crate's package name
to its member path. An entry covers only the crate at that path: a crate with a
listed name at another path is reported, until the entry's path is updated,
so a listed crate that moves needs a one-line baseline edit, and a removed
crate's name can't be reused elsewhere.

- `no_new` (required): a matching crate the baseline doesn't list at its path,
  shown on the `name =` line of its `Cargo.toml` (or the `[lib] name` line, if
  only the library's name matches); and an entry a pull request may not list,
  shown on the entry's line, so it can't list its own new crate. With
  `--base-baseline`, entries are compared with the base branch's
  `[crate_names]`: an entry whose name it lacks is reported, and updating the
  path of an existing entry is not. Without a copy of that table, because the
  base predates the rule or wasn't given, only the 16 crates that matched when
  the rule was added (`BOOTSTRAP` in `src/rules/crate_names.rs`) may be
  listed. A table that doesn't parse counts as empty, with a warning, as does
  a copy that isn't TOML at all, under the one warning for that copy.
- `stale_entries` (required): an entry whose crate is gone or renamed, or no
  longer matches; an `allow` name that no workspace member has, or that
  doesn't match.
- `policy_changed` (advisory): every difference in `[rules.crate_names]` from
  the base branch's `ARCHITECTURE.toml`, given with `--base-architecture`: a
  token added or removed, an `allow` name added or removed, a mode changed,
  or the whole table new. Each is shown on its line in `ARCHITECTURE.toml`, so
  a loosened policy is visible in review. That copy is read leniently: other
  tables and unknown keys are ignored, and one that can't be parsed skips the
  behaviour with a warning. Without the flag, it is skipped too, and one line
  after the summary says so.

`--write-baseline` keeps each entry whose crate still matches at the entry's
path, removes the other entries, and never adds one: it prints `not added: …`
for each matching crate without an entry, and `not updated: …` for an entry
whose crate is at another path, which it leaves for a deliberate edit. Unlike
for the other tables, it lists no entries to paste: a hand-added entry fails
`no_new`. It always writes the `[crate_names]` table, even when empty, after
the other tables; `--write-baseline=crate_names` updates it alone.

Module names aren't checked. Catch-all modules haven't been appearing in the
history, a module's reach is limited to its crate, and a check on module names
is easy to evade (`util.rs` becomes `support.rs`) without changing what the
module holds.

## Layers

`layers` keeps every workspace crate in a layer and its dependencies pointing
down the stack. The layers are directories under `crates/`, bottom-up:

| Layer | Holds |
|---|---|
| `l10_foundation` | generic building blocks that name nothing SPACE-specific |
| `l20_domain` | models (types and the rules that keep them valid) and protocols (wire schemas and conversions), without I/O |
| `l30_storage` | stores, the only crates that reach a database, private to the crates that own their state; and coordinators, which run one transaction across stores |
| `l40_api` | use cases and their entry points (handlers, loops, sweepers, jobs), and each service's `*-client` |
| `l50_app` | thin mains that compose API crates |
| `test_support` | test doubles and fixtures, which any other kind of crate in the stack reaches only through `[dev-dependencies]`; a test-fixtures crate, beside the crate whose rows or objects it writes, is test support too |
| `tools` | repository tools, never shipped; nothing depends on them |

A crate in `crates/<layer>/` takes its layer from the directory. Below it, the
crate's path is its package name without `pplx-space-`, split on `-`:
`pplx-space-sbx-mgr-client` in `l40_api` is at `crates/l40_api/sbx/mgr/client`.
A crate may sit one directory below its name's path (a leaf without `-`); use
one where another crate's name in the layer would nest, such as `server` for a
service: `sbx-mgr` beside `sbx-mgr-client` is at
`crates/l40_api/sbx/mgr/server`. Every crate is in a layer directory now, so
`ARCHITECTURE.toml` has no `[rules.layers.unmoved]` table; archcheck still
reads one if it is present. A new crate goes in a layer directory, and a
crate changes layer by moving into that layer's directory, not by editing an
entry.

A **test-fixtures crate** is a crate in a stack layer's directory
(`l10_foundation` to `l50_app`) whose package name ends in `-test-fixtures`,
such as `pplx-space-sandbox-test-fixtures` at
`crates/l30_storage/sandbox/test/fixtures`: test support that sits beside the
code it supports. The `<area>/test/fixtures` path alone does not make a
test-fixtures crate: the name does, and `layout` ties the name to the path.
archcheck checks it as a test_support crate, except that its own edges to the
stack follow its directory's row of the matrix:

- Any other kind of crate in the stack reaches it only through
  `[dev-dependencies]` (`test_only`), and an `allowed_edges` entry can't
  change that. test_support crates and tools may use it as a normal
  dependency, and so may another test-fixtures crate whose directory's row
  allows this one's directory (see the `direction` item below).
- It builds only a library: a `bin`, `cdylib`, `staticlib` or `dylib`
  target, from `[[bin]]`, `src/main.rs`, `src/bin/*.rs` or a `crate-type`, is
  a `test_only` finding on its `name =` line, which no baseline or
  `allowed_edges` entry covers. Its build script, tests, examples and benchmarks may stay.
- So, while `placement` and `test_only` report nothing, no library, binary
  or build script of any other kind of crate in the stack links a
  test-fixtures crate; only its tests, examples and benchmarks can, through
  `[dev-dependencies]`. A test-fixtures crate builds no binary or loadable
  library itself.
- Its normal and build dependencies on stack crates follow `direction`, and
  its dev-dependencies `dev_direction`, by its directory's layer and the
  target's directory's layer, a test-fixtures crate's included, but without
  the client, store and coordinator rules: it needs no `store_users` entry.
  It may depend on test_support crates as normal dependencies, and never on
  tools.
- The storage, state and domain checks leave it out, as they do a
  test_support crate: it declares no state, and its SQL isn't read as a
  store's.
- `layout` checks its path in its directory:
  `pplx-space-sandbox-test-fixtures` is at `<layer>/sandbox/test/fixtures`.

A crate in `test_support` or `tools` is what its directory says, whatever its
name: `pplx-space-db-test-fixtures`, the database setup every area's tests
use, is a test_support crate at `crates/test_support/db/test/fixtures`. The
row helpers it also holds are there already and are not precedent for adding
more. A crate named
`*-fixtures` without `-test` is no test-fixtures crate. The rule is
`is_test_fixtures` in `src/rules/layers/graph.rs`.

Normal and build dependencies follow this matrix; the checks below say what
each finding means and how to fix it.

| From | May depend on |
|---|---|
| Foundation | Foundation |
| Domain | Domain, Foundation |
| Storage | Domain, Foundation, a `storage_handles` crate, and another store that lists it as a user; never a coordinator |
| API | API, Domain, Foundation, and the stores and coordinators that list it as a user; a `*-client` only Domain, Foundation and other clients |
| App | API, Domain, Foundation; never another app or an `l30_storage` crate |
| a test-fixtures crate | the layers its directory's row names, any store or coordinator among them without a user entry, and test_support; never tools |
| test_support, tools | anything but tools |

```toml
[rules.layers.unmoved]                 # crates outside the layer directories
l10_foundation = ["pplx-space-byte-size"]

[rules.layers.store_users]             # store → the crates that own its state and use it, and the coordinators that call it
pplx-space-sandbox-store = ["pplx-space-api"]

[rules.layers.coordinator_users]       # coordinator → the API crates that run its transaction
pplx-space-sandbox-coordinator = ["pplx-space-api"]

[rules.layers.allowed_edges]           # edges the matrix forbids, allowed by name
pplx-space-db-migrator = ["pplx-space-db-migrate"]

[rules.layers.storage]                 # see Storage access below
drivers = ["sqlx", "rusqlite"]         # packages that reach a database or object storage
helpers = ["pplx-space-s3-http-client", "pplx-space-sqlite"]  # every storage helper

[rules.layers.storage.codec_facades."pplx-space-sql-codec".exports]  # what a codec facade re-exports
sqlx = ["Type", "postgres::PgTypeInfo"]   # paths below each driver's root, each exactly

[rules.layers]
protocols = ["pplx-space-events"]      # protocols without a *-protocol or *-proto name; see Domain
storage_handles = ["pplx-space-postgres-pool"]  # Storage crates that provide the Postgres stores' database handles; API users stay listed

[rules.layers.domain_fences]           # packages no Domain crate depends on, by family
runtime = ["tokio"]
http = ["hyper", "reqwest"]

[rules.layers.placement]
mode = "required"
# ...and layout, test_only, clients, store_edges, coordinators,
# coordinator_edges, driver_reexports, stale_entries and
# policy_changed, each with a mode, and direction, dev_direction,
# storage_access, codec_features, domain_dependencies and model_protocol, each
# with no_crossing, no_new_entries and stale_entries.
```

The checks, each with its own mode:

- `placement`: a crate outside the layer directories without an `unmoved`
  entry, shown on the `name =` line of its `Cargo.toml`; and, with
  `--base-architecture`, an `unmoved` entry the base branch's copy lacks, or
  lists in another layer, shown on the entry's line, since the list only
  shrinks and a crate changes layer by moving into that layer's directory.
  Editing an entry's layer would let the crate's edges follow another row
  of the matrix without that move, so `policy_changed` reports it too. If
  the base branch has no `[rules.layers]`, the whole list is new and only
  `policy_changed` reports it.
- `layout`: a crate in a layer directory at another path than its name's,
  with or without a leaf, or with another crate inside its directory (shown
  on the outer crate, which takes a leaf; if it already has one, one of the
  two moves). Crates outside the layer directories aren't checked.
- `direction`: a normal or build dependency the matrix forbids, shown on the
  manifest line that declares it. The finding names the items the crate's
  production files use from the other one, and the fixes: move those items
  down; move the crate up into the other crate's layer directory, with its
  dependents whose layer would then point the wrong way, by a normal, build
  or dev edge (not checked against the client and store rules), unless the
  other crate is an app (the advice to move up to `l30_storage` adds that
  the stores the crate uses must then list it, and to move a `*-client` up
  to `l40_api`, that it may then depend only on Domain, Foundation and
  clients); or invert the edge through a trait. An
  app depending on an app moves the shared code into an API crate; one
  depending on a store goes through the API crate that owns it. A
  test-fixtures crate's finding has one fix: remove the dependency, or move
  what it uses out of the other crate into a crate that crates in its
  directory may depend on.
- `dev_direction`: a dev-dependency on a higher layer. Tests may use their
  own and lower layers and test_support, including another service's real
  server or store; the client and store rules don't apply to them, and
  test_support and tools crates may dev-depend on any layer but tools. A
  test-fixtures crate's dev-dependencies follow its directory's layer. A
  dev-dependency that duplicates a normal or build one is checked only as
  that. Fix by moving the fixtures into test_support or down, or the tests
  up; a test-fixtures crate, by removing the dependency or moving what it
  uses into a crate that crates in its directory may dev-depend on.
- `test_only`: a normal or build dependency on a test_support crate, a
  test-fixtures crate included, from any other kind of crate in the stack;
  any dependency on a tools crate; or a test-fixtures crate that builds a
  binary or a loadable library (a `bin`, `cdylib`, `staticlib` or `dylib`
  target). Tools, test_support crates and test-fixtures crates may use
  test_support as a normal dependency. An
  `allowed_edges` entry, which exempts an edge from `direction`, `clients`,
  `store_edges`, `coordinators` and `coordinator_edges`, never exempts one
  from `test_only`.
- `clients`: a `*-client` crate in `l40_api` depending on anything but
  Domain, Foundation and other clients, such as its own service or a store.
  The fix is a protocol crate in Domain that both depend on.
- `store_edges`: an API or Storage crate depending on a store whose
  `store_users` doesn't list it. The fix is the owner's API, or for a store,
  which can't depend on one, moving the read into the owning store; or, if
  the crate owns the state, listing it. A coordinator is listed as a user of
  each store it has a normal or build dependency on. The exception is a
  store in `[rules.layers] storage_handles`, which provides the database
  handle types Postgres stores use (`pplx-space-postgres-pool`'s `Db`, `Tx`,
  `Executor` and `DbError`): any Storage crate, store or coordinator, may
  depend on it without an entry. An API crate still needs one, so its list
  says which services hold a database handle.
- `coordinators`, `coordinator_edges` and `driver_reexports`: see
  [Coordinators](#coordinators).
- `stale_entries`: an `unmoved` entry for a crate that is gone or now in a
  layer directory; a `store_users` entry for something that isn't a store,
  or listing a crate that is gone, a client, one outside API and Storage, or,
  in a `storage_handles` crate's entry, a Storage crate, which allows
  nothing, or a user that no longer uses the store: one with no normal or
  build dependency on it, since the list says who uses the store today; a
  `storage_handles` entry that is gone, outside `l30_storage` or a
  coordinator; an `allowed_edges` entry whose normal or build dependency is
  gone, that needs no exception, or that is for a `test_only` edge, which it can't
  exempt; a `[rules.layers.storage]` `helpers` entry that is gone or outside
  `l10_foundation`; a `codec_facades` entry that is gone, outside
  `l10_foundation` or also a helper, and one of its exports that no file of the
  facade re-exports, an empty export list, or an export key for no driver
  it depends on; a `protocols` entry that is gone, outside `l20_domain` or a protocol by its
  name already; a `coordinator_users` entry for something that isn't a
  coordinator, or listing a crate that is gone, a client, or one outside
  API, which allows nothing, or a user with no normal or build dependency on
  the coordinator; a `store_users` entry for a coordinator, whose users go
  in `coordinator_users`; a `[rules.layers.domain_fences]` package that is a driver or
  a storage helper, which `storage_access` checks instead, or a Foundation
  crate that its own dependencies fence already; and, with the state
  checks, a `[rules.layers.state.co_writers]` grant that allows nothing (see
  [State ownership](#state-ownership)). An entry naming a crate without a
  layer isn't stale: the crate's `placement` finding covers it. Each is
  shown on its line in `ARCHITECTURE.toml`, except an empty export list,
  which is shown on its facade's header line.
- `policy_changed`: every difference in `[rules.layers]` from the base
  branch's `ARCHITECTURE.toml`, given with `--base-architecture`: an
  `unmoved` entry added or moved to another layer, a store user or allowed
  edge added or removed, a coordinator user added or removed, a protocol
  or storage handle crate added or removed, a driver, helper or
  codec facade added to or removed from
  `[rules.layers.storage]`, a facade's export added or removed, a
  package added to, removed from or moved between
  `[rules.layers.domain_fences]` families, a shared catalog, or one of its
  databases, or a co-writer grant added or removed (see [State
  ownership](#state-ownership)), a mode changed, or the whole table new. A
  removed `unmoved` entry is one only if its crate moved into another
  layer's directory than the entry's (shown on the `unmoved` header, or the
  first `[rules.layers…]` one); otherwise its crate moved where the entry
  said, was deleted, or is a `placement` finding. A base with
  `[rules.layers]` and a branch without it gets one advisory finding on line
  1 of `ARCHITECTURE.toml`: the whole rule was removed and no longer runs.
  The copy is read as for `crate_names`; a
  `[rules.layers]` of another shape skips this behaviour and `placement`'s
  comparison with a warning (on a branch without the rule, the check for its
  removal), and `crate_names.policy_changed` still runs.

`direction` and `dev_direction` have baseline tables, `[layers.direction]`
and `[layers.dev_direction]`, which map each package to the packages it
depends on against the check today, one per line; so do `storage_access`,
`codec_features` (see [Storage access](#storage-access)),
`domain_dependencies` and `model_protocol` (see [Domain](#domain)). Package names, not
paths, so moving a crate into its layer directory leaves its entries alone.
Each check has three behaviours:

- `no_crossing`: an edge with the check's problem that its table doesn't
  list;
- `no_new_entries`: an entry the base branch's copy of the table lacks,
  given with `--base-baseline`. If the base branch has no layers rule yet
  (neither a `[layers]` key in its baseline nor, with `--base-architecture`,
  a `[rules.layers]`), or its `[rules.layers]` has none of the check's modes,
  as before the check existed, every entry is reported as advisory instead,
  as the pull request seeding the table. Otherwise a copy without the table,
  such as one with a `[layers]` key but not the table, or one whose
  `ARCHITECTURE.toml` has a `[rules.layers]` this branch can't read,
  tolerates nothing. Without the flag, or with a `[layers]` key or table
  that doesn't parse, it is skipped with a line after the summary;
- `stale_entries`: an entry whose edge is gone, whose package is gone or has
  no layer, or that the check no longer reports, such as a dev entry whose
  dependency is also a normal one.

`--write-baseline` keeps the entries that are still violations, removes the
rest, and adds none: it prints `not added: …` for each edge without one,
saying to fix the dependency, since an entry added by hand fails
`no_new_entries`; a reviewed, permanent exception to `direction` goes in
`[rules.layers.allowed_edges]`, which `policy_changed` reports,
`dev_direction` and `model_protocol` have no exception path, a crate that
has to reach storage for good becomes a store or a storage helper (see
[Storage access](#storage-access)), and a Domain crate that needs a fenced
package is not Domain code and moves to its layer (see [Domain](#domain)).
As for `crate_names`, it lists no TOML to paste. It always writes every
layers table, `[layers.unowned]` with the state checks, after the tables of
caps and before `[crate_names]`; `--write-baseline=layers.<check>` updates
one, creating it if the file lacks it.

### Coordinators

`l30_storage` holds two kinds of crate. A **store** owns its tables or
objects and holds all of their SQL; every statement it runs writes only its
own tables, except where a `[rules.layers.state.co_writers]` grant allows
another store's table. A **coordinator** is an `l30_storage` crate whose package name
ends in `-coordinator`, at `<area>/coordinator` (`pplx-space-<area>-coordinator`):
it runs one transaction across two or more stores, calling each store's
verb for that store's own rows, and documents the lock order. Every other
`l30_storage` crate but a test-fixtures crate (`*-test-fixtures`; see
[Layers](#layers)), which is test support, is a store. A coordinator owns no
tables, holds no SQL and depends on no driver, storage helper or codec facade
(`[rules.layers.storage]` in `ARCHITECTURE.toml`): only Domain crates, other
Foundation crates, the stores that list it as a user, and the
`storage_handles` crates, such as `pplx-space-postgres-pool`, which need no
entry. The checks:

- `coordinators`: a coordinator with a `[package.metadata.space.state]`,
  shown on the table's line, since it owns no tables; an `l30_storage` crate
  whose path below the layer ends in `coordinator` but whose name doesn't
  end in `-coordinator`, shown on its `name =` line, since archcheck would
  check it as a store (`layout`'s leaf rule accepts `<area>/coordinator`
  for `pplx-space-<area>`, so only this check makes name and path agree); a
  coordinator in a leaf directory below `<area>/coordinator`, such as
  `<area>/coordinator/server`, shown on its `name =` line, since the same
  leaf rule would accept it but a coordinator sits exactly at
  `<area>/coordinator` (`layout` reports any other path); and a
  coordinator's normal or build dependency on another coordinator, shown on
  the manifest line that declares it: coordinators don't nest, so
  the outer one calls the stores' verbs itself, in the inner one's lock
  order, or the two merge.
- `coordinator_edges`: an API crate depending on a coordinator whose
  `[rules.layers.coordinator_users]` entry doesn't list it, and a store
  depending on any coordinator, listed or not: a coordinator's edges point at
  stores, never from them. Only API crates are listed; `stale_entries`
  reports any other user.
- `driver_reexports`: a `pub use` or `pub extern crate` that starts with one
  of a Storage crate's driver dependencies, by the name its code uses for
  it, at the top level of the crate's library root or in a `pub mod` block
  there, which would hand the crate's users the driver. The root is read
  with syn, as a codec facade's source is (see [Storage
  access](#storage-access)), so a finding is on line 1 of the file and names
  the full path re-exported. Items only tests compile, under `cfg(test)`
  or an `all(…)` that includes `test`, are skipped; `any(test, …)` is not.
  A root syn can't parse is skipped, since rustc reports it, and so is a
  root outside the crate's `src/`, which archcheck doesn't read; a driver
  re-exported from another module, or through a type alias, is not seen.

A coordinator is no store for the other checks either: `storage_access` and
`codec_features` report its driver, helper and codec facade dependencies and
the driver features it enables, as they do an API crate's, with a fix that
moves the code into the store that owns the rows; `state.declarations` asks
it for no state table, and its declaration makes no table owned;
`state.writes` reports its write statement that names a store's table,
whatever it declares or is granted, since a coordinator holds no SQL; and a
co-writer grant to a coordinator allows nothing. Like `store_users`, a
`coordinator_users` entry is a policy change that
`policy_changed` reports, and an `allowed_edges` entry exempts an edge from
`coordinators` and `coordinator_edges` as it does from `store_edges`.

### Storage access

Nothing above Storage talks to a database or object storage directly,
Foundation does only in a storage helper, which names nothing
SPACE-specific, and Domain and other Foundation crates hold at most a
**codec**, the impls that encode a type into a driver's values and decode it
back, written against a codec facade. `[rules.layers.storage]` says what
that means:

- `drivers`: the packages outside the workspace that reach a database or
  object storage, such as `sqlx`, `rusqlite`, `redis`, `deadpool-redis` and
  `aws-sdk-s3`, and their sub-crates, so that depending on `sqlx-core`
  instead of `sqlx` is no way around the checks. At least one.
- `helpers`: every **storage helper**, an `l10_foundation` crate that names
  nothing SPACE-specific and may reach storage, such as `pplx-space-sqlite`;
  `policy_changed` reports each change to the list. Derivation only checks
  that the list is complete: an `l10_foundation` crate with a required
  (normal or build, not optional) dependency on a driver that `helpers`
  doesn't list is a `storage_access` finding on that dependency, saying to
  add it to `helpers`, whose change `policy_changed` reports for review,
  and is no helper until it is listed. A listed helper need not depend on a
  driver: `pplx-space-s3-http-client`, which plugs an HTTP connector into
  an `aws-sdk-s3` client without depending on it, is the one derivation
  can't see.
- `codec_facades` (`[rules.layers.storage.codec_facades.<package>]`): the
  **codec facades**, `l10_foundation` crates that re-export only the items
  a codec needs from a driver, behind features that turn on an optional
  dependency on it, such as `pplx-space-sql-codec`, whose `postgres`
  feature gives `Type`, `Encode`, `Decode` and the Postgres value types of
  `sqlx`, and whose `sqlite` feature gives `ToSql`, `FromSql` and the
  value types of `rusqlite`. Each facade's `exports` lists, by driver, the
  paths below the driver's root that its `pub use` items may name, each
  exactly, such as `postgres::PgTypeInfo` for `sqlx` or `types::ValueRef`
  for `rusqlite`; where the facade puts an item doesn't matter. These are
  what every codec may use, so `policy_changed` reports a facade or an
  export added or removed, for review as a change to this policy: a query,
  pool, connection, executor, transaction or row is never one.
  `storage_access` reads each facade's source, all of its `src/`, which
  must hold its library's root `src/lib.rs`, with syn, a Rust parser, and
  strictly: only `pub mod name { … }` blocks of such items and `pub use
  <driver>::<path>;` items, a path or a `{…}` group of them with no
  `self`, glob or rename, each path listed for that driver, with
  `#[cfg(…)]` and `#[doc = "…"]` attributes, which doc comments are, and
  comments. Anything else, such as a `fn`, a `struct`, a `macro_rules!`,
  `mod name;`, a `pub(crate)` item, a `pub use` of another crate, an
  unlisted path, or a file syn can't parse, is a `storage_access` finding,
  which no baseline entry tolerates. It is on line 1 of the file, naming
  the item, or, for a file syn can't parse, giving syn's error without a
  position: without proc-macro2's `span-locations` feature, which would
  build proc-macro2 a second time in a workspace build and rebuild every
  proc macro once, syn gives no line numbers. A listed crate that is outside
  `l10_foundation` or a helper is no facade, and its entry is a
  `stale_entries` finding. Once the facade's library is `src/lib.rs`,
  these are `stale_entries` findings too, so the lists only shrink: an
  empty list, a driver key naming no driver the facade has a normal
  dependency on, and, when every file reads cleanly, a listed path that no
  file of its `src/` re-exports. Only a driver whose list is non-empty, and
  that the facade depends on, gets the hint to use the facade.

Two checks, each with the three baselined behaviours above and a table
keyed by package:

- `storage_access`: only stores and helpers may have a normal or build
  dependency on a driver, helper or codec facade; a coordinator is no
  store. An optional dependency
  counts too, since a feature turns it on, with two exceptions, each an
  optional normal dependency, under `[dependencies]` or a
  `[target.'cfg(…)'.dependencies]` table: an `l10_foundation` or `l20_domain`
  crate's on a facade, a codec behind a feature of the crate's own, and a
  facade's own on a driver, behind the facade's features. `codec_features`
  covers whoever turns those features on. Nothing else is exempt: an
  optional driver dependency of any other `l10_foundation` or `l20_domain`
  crate, a required dependency on a facade, a `[build-dependencies]` entry
  on a facade or driver, the facade's included, and a facade's dependency
  on a helper are findings. With `pplx-space-sql-codec` a facade, for a
  Domain crate's `sqlx` feature:

  | The crate's manifest | Finding |
  |---|---|
  | `pplx-space-sql-codec = { workspace = true, optional = true }`, `sqlx = ["dep:pplx-space-sql-codec", "pplx-space-sql-codec/postgres"]` | none: a codec, written against `pplx_space_sql_codec::Type` and the rest |
  | `sqlx = { workspace = true, optional = true }`, `sqlx = ["dep:sqlx"]` | one: an optional driver dependency |
  | `pplx-space-sql-codec = { workspace = true }` | one: a codec's facade is optional |
  | the facade under `[build-dependencies]`, optional | one: a build script is no codec |
  | `pplx-space-sql-codec` itself, with `sqlx = { workspace = true, optional = true }` behind `postgres` | none, if its source re-exports only its listed exports |

  A facade's items are the drivers' own, so an impl of
  `pplx_space_sql_codec::Type` is one of `sqlx::Type` for the store that
  binds the type. The finding is shown on the
  manifest line that declares the dependency, names the items the crate
  uses from it, and gives the fixes for its kind: an API crate moves that
  code into a store that lists it as a user and calls the store, or, for a
  generic mechanism, into a storage helper that such a store calls; an app,
  which never depends on a store, uses the API crate that owns the state;
  a client, which never depends on one either, moves the storage work into
  its server, behind its protocol; from Domain or Foundation, anything but
  a codec belongs in a store (the one that persists the types, from
  Domain), or, from Foundation, a crate that names nothing SPACE-specific
  can be added to `helpers`, and for a driver that a facade exports, a
  codec depends on that facade instead, optional and behind its codec
  feature; a required or build dependency on a facade becomes an optional
  normal one; and a facade's own forbidden dependency becomes an optional
  normal dependency on a driver or goes, since listing the facade in
  `helpers` would make it no facade (`--write-baseline`'s `not added`
  line says the same). Moving the code into a
  new helper never lets the original crate depend on that helper:
  `storage_access` checks that edge too. `[layers.storage_access]` maps each
  package to the drivers, helpers and codec facades it depends on, such as
  `pplx-space-api = ["sqlx"]`.
- `codec_features`: a **driver feature** is a feature of a crate other
  than a store that turns on an optional dependency on a driver or helper, with
  `dep:<name>`, `<name>/<feature>` or Cargo's implicit feature for the
  dependency, that turns on an optional dependency whose `features` or
  default features include another crate's driver feature, or that
  forwards to another driver feature, its own or another such crate's
  (`<name>/<feature>` or `<name>?/<feature>`). Stores and helpers may
  enable one: with `features = […]` on a normal or build dependency,
  through its default features when `default` is a driver feature, or by
  forwarding from their own `[features]`. An `l10_foundation` or
  `l20_domain` crate may enable one only behind a feature of its own, on an
  optional dependency or by forwarding, such as `sqlx =
  ["dep:pplx-space-sql-codec", "pplx-space-sql-codec/postgres"]`, or a
  Domain crate's `sqlx = ["pplx-space-semver/sqlx"]`, as its codec is
  exempt from `storage_access`: that feature is then a driver feature
  itself, checked the same way. Any other crate's enabling is a finding,
  so an API crate that enables a codec feature gets one and a store does
  not. The finding is shown
  on that dependency's or `[features]` item's line and says which driver the
  feature reaches. `[layers.codec_features]` maps each package to the
  `<package>/<feature>` entries it enables, such as `pplx-space-api =
  ["pplx-space-sandbox-model/sqlx"]`. A store's own driver features are not
  checked: depending on a store is how an API crate reaches storage, and a
  feature that reaches a driver only through a store's is no driver feature.

Dev-dependencies are not checked: tests may open a database. Test support,
test-fixtures crates included, and tools are left out of both checks. A
finding that is stale names the reason: the crate or the dependency is gone,
the crate is now a store, a helper or left out, the target is no longer a
driver, helper or facade, a Foundation or Domain crate's dependency on a
facade or its enabling behind its own feature is a codec, a facade's driver
dependency is its feature, or the feature no longer reaches a driver.

There are no per-edge exceptions, as `allowed_edges` gives the matrix: a
crate that has to reach storage for good becomes a store, in `l30_storage`,
or, if it names nothing SPACE-specific, a storage helper (see below). Moving
it into `l30_storage` is reviewed as a change to its layer, and listing it in
`[rules.layers.storage] helpers`, which every helper needs, is a policy
change, which `policy_changed` reports. For a Foundation crate's driver
dependency that makes it a helper the list lacks, `--write-baseline`'s `not
added` line says to add it to `helpers`. A violation to fix later gets no
entry: a hand-added one fails `no_new_entries`.

### Domain

`l20_domain` holds two kinds of crate. A **protocol** holds wire schemas and
the conversions between them and the models: a Domain crate whose package
name ends in `-protocol` or `-proto`, or that `[rules.layers] protocols`
lists, such as `pplx-space-events`. Every other Domain crate, but a
test-fixtures crate, which is test support, is a **model**: types and the
rules that keep them valid. A crate that holds both, until it
is split, counts as a model. Domain does no I/O, except generating IDs in ID
constructors and logging, and reaches a database driver only for a codec,
through an optional dependency on a codec facade (see [Storage
access](#storage-access)). Two checks, each with the three baselined
behaviours above and a table keyed by package:

- `domain_dependencies`: no Domain crate has a normal or build dependency,
  optional or not, for any target, on a fenced package. Each family of
  `[rules.layers.domain_fences]`, such as `runtime`, `http`, `cloud` or
  `kube`, is an exact list of package names, so a new package is added by
  hand. tonic and prost are not listed: protocols build on them. The
  workspace's own I/O crates are derived, as storage helpers are: an
  `l10_foundation` crate with a required (normal or build, not optional)
  dependency on a fenced package is fenced under that package's family, to a
  fixpoint, so a crate wrapping such a crate is fenced too, and the finding
  names the dependency that fenced it. Features are
  not followed, neither in that derivation nor in the features a Domain
  crate turns on, so a crate that does I/O only behind a feature is listed,
  such as `pplx-space-observability` under `runtime`, whose `otel` feature
  brings tokio in, unless a required dependency fences it already, as
  `pplx-space-metrics-emit` fences `pplx-space-feature-flags`. A listed package
  that is a driver or a storage helper is left to `storage_access`, which
  reports it from Domain already, and is a `stale_entries` finding, as is a
  listed Foundation crate that its own dependencies fence already. The
  finding is shown on the
  manifest line that declares the dependency, names the family and the
  items the crate uses from it, and gives the
  fixes: move that code into the `l40_api` crate that does the I/O, or into
  an `l10_foundation` mechanism that names nothing SPACE-specific, and pass
  the Domain crate plain values or a trait it defines; or move a crate that
  is not Domain code to its layer. `[layers.domain_dependencies]` maps each
  package to the fenced packages it depends on, such as
  `pplx-space-net-common = ["tokio"]`. Dev-dependencies are not checked,
  and only declared dependencies are: a protocol's tonic brings tokio and
  hyper into its build regardless.
- `model_protocol`: no model has a normal or build dependency on a protocol.
  Protocols convert between the wire and the models, so they depend on the
  models, and on other protocols, never the other way. The finding names the
  items the model uses from the protocol and the fixes: move them into a
  model and convert in the protocol, or split the model's wire code into a
  protocol crate of its own. `[layers.model_protocol]` maps each model to the
  protocols it depends on.

### State ownership

With `[rules.layers.state]`, the layers rule also checks which store owns
each table. Each store declares the tables it owns, by database, in its own
`Cargo.toml`:

```toml
[package.metadata.space.state]
postgres = ["sandboxes", "sandbox_snapshots"]   # db/postgres
sqlite.sandbox-manager = ["jobs", "sandboxes"]  # db/sandbox-manager
```

A database's namespace is `postgres` for `db/postgres` and
`sqlite.<database>` for every other directory under `db/` that is not a
shared catalog. An empty list puts the store in that database without owning
a table there, and an empty table declares a store without a database. The
table is read strictly: an unknown key, such as a misspelled namespace or a
`co_writer` one, a value that is not a list of names, or two names of one
table in a namespace, such as `"x"` and `"public.x"` in `postgres`, exits 2.
In SQLite, whose default schema is `main`, those are two tables, and
`"x"` and `"main.x"` are one.

A namespace line is reviewed like a grant: listing a database, even with an
empty list, widens what the store may write. A write statement's table is
looked up in each database the store declares (see `state.writes`), so with
`sqlite.<database> = []` a store may write any table of that name that
database has without an owner, although another store owns a table of the
same name elsewhere. The manifest diff is where review sees it;
`layers.policy_changed` does not.

A store that must write a table another store owns, an approved exception
such as the sandbox store orphaning a snapshot's storage location, is its
co-writer by a grant in `ARCHITECTURE.toml`, not in its own manifest, so that
adding one is a policy change `layers.policy_changed` reports for review:

```toml
[rules.layers.state.co_writers.postgres]     # or .sqlite.<database>
# Deleting a sandbox orphans its snapshots' storage locations for cleanup.
# Temporary: the write folds into snapshot-store.
snapshot_storage_locations = ["pplx-space-sandbox-store"]   # table = the stores granted it
```

Each grant has a comment saying why the store writes another store's table
and whether that is permanent or temporary; a temporary grant names the work
that removes it.

A grant's keys are read as strictly as the manifests', and a store listed
twice for a table, or two keys of a namespace that name one table, such as
`sandboxes` and `"public.sandboxes"`, exit 2, so `policy_changed`, which
compares grants by table, reports every grant added or removed.

The live tables of a database are what its catalog's migrations leave: its
top-level `*.up.sql` files, in SQLx's version order, applied one after
another. `CREATE TABLE` adds a table, `DROP TABLE` removes each it lists (one
it never saw, with `IF EXISTS`, is fine), and `ALTER TABLE … RENAME TO`
renames one in its schema; a `TEMP` or `TEMPORARY` table, or one in SQLite's
`temp` schema or Postgres's `pg_temp` (or a `pg_temp_<n>`), is not live, and
a `DROP` or `RENAME` of one changes no live table. Comments, `'…'` strings and
`$tag$…$tag$` bodies are not read, so DDL inside a function is not either;
a `[` is read as the database reads it (see `state.writes`).

Tables are named as each kind of database names them, in live tables and
write statements alike. A name may be quoted as `"…"`, or, as SQLite allows,
`` `…` `` or `[…]`. In Postgres (`postgres`), an unquoted name is folded to
lower case and a quoted one keeps its case, so `"Jobs"` and `jobs` are two
tables; the default schema is `public`. In SQLite (`sqlite.<database>`), no
name keeps its case, quoted or not; the default schemas are `main` and
`temp`. A table in a default schema is named without it, so `public.x` is
`x` in Postgres and `main.x` is `x` in SQLite, while `main.x` stays
`main.x` in Postgres; one in another schema keeps it, as `audit.x`. Of a
name of three parts, such as Postgres's `space.public.x`, the last two are
read. A declaration or a grant names a table as its database stores it,
which in Postgres is case by case: `x` for a table created as `X` or `x`,
and `X` for one created as `"X"`. Its parts are read as SQL's are, so a
`.` inside quotes is part of a name: `'audit."events.v1"'` is the table
`events.v1` in the schema `audit`, as `CREATE TABLE audit."events.v1"`
creates it; unlike in SQL, an unquoted part keeps its case. A table is reported where it was
created, even after a rename. `history/` and `*.down.sql` are
not read, nor are SQLx's and the migrator's own bookkeeping tables, which no
catalog creates. A shared catalog, such as `db/common`, is no database:
`[rules.layers.state.shared_catalogs]` lists the databases it is applied to,
and its tables are live in each of them, before their own catalog's.

```toml
[rules.layers.state.shared_catalogs]
common = ["build-manager", "runtime-manager", "sandbox-manager", "template-manager", "volume-manager"]

[rules.layers.state.declarations]
mode = "required"
# ...and owners, writes and pending, each with a mode, and unowned with
# no_crossing, no_new_entries and stale_entries.
```

A shared catalog or a database it lists that is not a directory under `db/`,
a shared catalog listed as a database, and `[rules.layers.state]` without
`[rules.layers.unowned]`, or the other way round, exit 2.

The checks, each with its own mode, shown on the manifest line they are
about unless said otherwise:

- `state.declarations`: a store (`l30_storage`, other than a coordinator)
  without a state table, shown
  on its `name =` line; a crate outside Storage with one, since only stores
  own or co-write tables; a namespace that is no database, such as a shared
  catalog's, whose tables are declared in each database instead.
- `state.owners`: a table two crates declare, once on each declaration.
  Keep it in the store whose state it is; the others move their writes into
  it, or are granted the table as co-writers if review approves.
- `state.writes`: a write statement in a store naming a table that another
  store owns, when this store is not its co-writer, or in a storage helper
  naming a declared table that no shared catalog creates. Shown on the
  statement's line. A write statement is a head of `INSERT [OR …] INTO`, `REPLACE INTO`,
  `UPDATE [OR …]`, `DELETE FROM`, `MERGE INTO` or `TRUNCATE [TABLE]`, in any
  case, followed by a table name: in a string literal of a production Rust
  file (plain, raw, byte or C, decoded, so a head across a line continuation
  or in a multi-line literal counts), or in a `.sql` file under the crate's
  `src/` outside `tests/`, such as one loaded with `include_str!`. SQL
  comments and `'…'` string values are skipped, but `$tag$…$tag$` bodies are
  read, as the code they are. A Postgres escape string, `E'…'`, ends at no
  `\'`. A comment marker inside a quoted name, such as `"a--b"`, starts no
  comment. `[` is read as each database reads it: in SQLite, `[…]` quotes a
  name up to the first `]`, `'`s included, as in `[a'--b]`; in Postgres, it
  is an array's or a subscript's, so the comments and strings inside it,
  as in `ARRAY['a' /* ] */]`, are skipped as anywhere else. The scan can't
  tell which kind of database a file's SQL is for, so each file is read
  both ways, and a name is looked up in each database as that kind reads
  it. Production files are archcheck's: everything
  under `src/` but `tests/` directories, `tests.rs` and `*_tests.rs`, so
  inline `#[cfg(test)]` code, and a file declared by `#[cfg(test)] mod x;`
  under another name, are scanned. Every store is scanned, whether or not it
  declares a database. A name is looked up in the databases the store
  declares that have the table, live or declared, and allowed if the store
  may write it in any of them: there it has no owner, or the store owns it
  or is granted it. The scan can't tell which database a statement runs
  against, so a name such as `jobs`, owned in one of the store's databases
  and unowned in another, is allowed. A name in none of the store's
  databases is reported if another store owns it in any database and this
  store is not granted it there, so a store can't write another store's
  table by leaving its database undeclared. The storage helpers
  (`[rules.layers.storage] helpers`) are scanned too. A helper declares no
  database, so a name it writes is looked up in every database, and it may
  write a declared table only where a shared catalog
  (`[rules.layers.state] shared_catalogs`) creates it, such as
  `db/common`'s `jobs`: there it acts for the store that declares the
  table, whose job queue wraps the helper. A table of the same name that a
  database creates itself is its store's, and an undeclared table is
  anyone's, as for a store. Only Storage crates and storage helpers are
  scanned: writes from other crates are `layers.storage_access`'s concern.
  No crate outside Storage but a storage helper may take a database
  driver, and the crates that still do are its baselined entries, which go
  as their code moves behind stores; until then those crates can write any
  table, which this check does not report. A head built at run time, split
  across literals with `concat!`, or in a trigger or migration, is not seen;
  nor is a `SET` list one crate renders for another's `UPDATE`, which counts
  for the crate with the head. Every string literal is read as SQL, so text
  that is not SQL is a false positive when it has a head and a name: an
  error message such as `"could not UPDATE sandboxes"` is read as a write
  to `sandboxes`. Reword such a message so that no head is followed by a
  table's name, as in `"sandbox update failed"`. Fix a finding by moving the statement into
  the owner and calling it, or, for a store's approved exception, by
  granting the store the table in `[rules.layers.state.co_writers]`; a
  helper has no grant.
- `stale_entries`, the layers rule's: a co-writer grant that allows nothing,
  on its line in `ARCHITECTURE.toml`, because its namespace is no database,
  the package is not a store, no store or the package itself owns the
  table, or none of the package's write statements names it.
- `state.pending` (advisory): a declared table that no migration creates
  yet: `declared, no migration creates it yet`. That is how a new table
  lands. The Postgres migration isolation guard
  (`scripts/check-postgres-migrations-isolated.sh`), which covers
  `db/postgres` only, keeps a pull request that adds a migration there from
  changing anything under `crates/`, so the
  owner's `Cargo.toml` can't change with it, and `unowned.no_new_entries`
  keeps the migration's pull request from listing the table as unowned. So
  the owning store declares the table first, reported here, and the
  migration follows in a pull request of its own, after which the table is
  live and owned. A declaration whose migration has landed under another
  name stays here: check the name.
- `unowned`, with a baseline table, `[layers.unowned]`, that maps each
  database namespace to its live tables that no store declares, one per
  line:
  - `no_crossing`: a live table no store declares and the table doesn't
    list, shown on the line of the migration that creates it;
  - `no_new_entries`: an entry the base branch's copy lacks. If the base
    branch has no state checks yet (no `[layers.unowned]` in its baseline
    and, with `--base-architecture`, no `[rules.layers.unowned]`), every
    entry is reported as advisory instead, as the pull request seeding the
    table;
  - `stale_entries`: an entry for a namespace that is no database, a table
    that is not live, or a table a store declares now.

`--write-baseline` keeps the `[layers.unowned]` entries still live without an
owner, removes the rest, and adds none, printing `not added: …` for each such
table without an entry; `--write-baseline=layers.unowned` updates it alone.

`layers.policy_changed` reports changes to `shared_catalogs`, including a
shared catalog added or removed with an empty list, which changes the
databases as much as one with databases does, to the co-writer grants and
to the state checks' modes. The declarations
themselves are in the stores' manifests, which the base branch's
`ARCHITECTURE.toml` and baseline don't include, so a changed declaration,
such as a new owner, is not reported: the manifest diff is what review sees.

To make a store the owner of a table, add the table to its declaration and
remove its `[layers.unowned]` entry, which `unowned.stale_entries` asks for.
To let a second store write a table, grant it the table in
`[rules.layers.state.co_writers]` with a comment saying why, and whether the
grant is permanent or, naming the work that removes it, temporary. A table no
store owns yet stays in `[layers.unowned]` until one does; the list only shrinks,
so a new table is declared by its owner before its migration lands (see
`state.pending`).

### Limits

- The checks see direct dependencies only: an edge through a re-export is
  not seen.
- A Foundation crate that gains a required driver dependency gets a
  `storage_access` finding until it is added to `helpers`, and is no helper
  before: its dependents get `storage_access` findings only once it is
  listed. Stores, other helpers, test support and tools are exempt.
- `codec_features` reads the feature requests in each crate's own manifest,
  not the features Cargo unifies for a build. A store that enables
  `sandbox-model/sqlx` makes every crate that depends on it build against
  `sandbox-model`'s `sqlx` impls whatever they request; one that drops
  `"sqlx"` from its own manifest loses its baseline entry, which
  `stale_entries` reports, but keeps the impls.
- The drivers are a hand-kept list, and `cargo metadata` runs with
  `--no-deps`, so a crate outside the workspace that wraps or re-exports a
  driver is not seen unless it is listed. A workspace crate that does is a
  storage helper only once it is in `l10_foundation` and listed in
  `helpers`.
- The package-keyed tables have no rename map. Renaming a package that a
  `[layers.*]` baseline entry names fails `no_new_entries` until its edges
  are fixed. Renaming one that an `unmoved` entry names fails `placement`,
  since its entry under the new name is new, until the crate moves into its
  layer directory; fixing its edges doesn't help.

### Adding a crate, a store user or an exception

- **A crate:** create it in its layer's directory, at the path its package
  name gives. If no layer fits, the crate probably holds two things; split it.
- **A test-fixtures crate:** a fixture that writes one area's rows or
  objects, for tests outside the crate that owns them, goes in that area's
  test-fixtures crate, at `<layer>/<area>/test/fixtures` named
  `pplx-space-<area>-test-fixtures` in the owning crate's layer; a fixture
  only the owning crate's tests use stays in those tests; test doubles and
  fixtures that are not one area's rows or objects go in
  `crates/test_support`. A test-fixtures crate builds only a library and
  needs no `[rules.layers]` entry.
- **A store user:** if an API or Storage crate owns state a store keeps, add it
  to the store's list in `[rules.layers.store_users]` with the dependency
  that uses it. `policy_changed` reports the change for review. A crate that
  only needs the data uses the owner's API instead, and one that stops using
  the store leaves the list, which `stale_entries` asks for. A Storage crate
  needs no entry for a `storage_handles` crate; an API crate does.
- **A coordinator user:** an API crate that runs a coordinator's
  transaction goes in its list in `[rules.layers.coordinator_users]` with
  the dependency that uses it, and the coordinator in the `store_users` list
  of each store it calls; `policy_changed` reports both.
- **An exception:** an edge the matrix forbids for good reason, such as the
  database migrator applying every store's migrations, goes in
  `[rules.layers.allowed_edges]` with a comment saying why; `policy_changed`
  reports it. A violation to fix later doesn't: it fails `no_crossing`, and
  a hand-added baseline entry fails `no_new_entries`.
- **A storage helper:** an `l10_foundation` crate that names nothing
  SPACE-specific goes in `[rules.layers.storage] helpers`, which lists every
  helper; `policy_changed` reports the change for review. One that wraps a
  driver's client without depending on the driver gets a comment saying
  why, since derivation can't see it.
- **A protocol:** name it `*-protocol` (or `*-proto`); a protocol with
  another name, such as one that predates the convention, goes in
  `[rules.layers] protocols`, which `policy_changed` reports.
- **A Domain dependency:** a package that does I/O, such as a new HTTP
  client or `aws-sdk-*` crate, goes in its `[rules.layers.domain_fences]`
  family; a Foundation crate built on one needs no entry. A Domain crate that needs one is not Domain code; there is no
  per-edge exception, and a hand-added baseline entry fails `no_new_entries`.
- **Moving a crate:** `git mv` it into its layer directory and remove its
  `unmoved` entry if it has one, which `stale_entries` asks for. Its layers
  baseline entries keep matching, but path-keyed configuration has to follow the
  crate: ratchet `include` and `allow`, ratchet baseline keys, and the
  member paths of `[crate_names]` baseline entries. `scripts/move_crates.py`
  does this, and rewrites every other reference, from a reviewed mapping.

## Test features

`test_features` keeps test-only features out of release binaries. Running
`cargo build --release` from the workspace root without `-p` selects
every member, and Cargo unifies a package's
features across the members a build selects, so a `test-support` that one
member enables on a normal dependency of another workspace crate is in every
binary those builds link with that crate. One enabled on a build dependency
is in the copy of that crate that build scripts use: Cargo keeps
build-dependency features apart from normal ones.
`//bazel:lint_release_features_test` and `//bazel:release_features_test` fail
when the bundle image graph enables `test-hooks` or
`test-support` on any package, or another `test-*` feature on a crate built
from this checkout; this rule reports the dependency edge that enables one,
in any member, on its manifest line.

```toml
[rules.test_features.normal_edges]
mode = "required"
```

A feature of a workspace crate is test-only when its name starts with
`test-`, as `test-support`, `test-hooks` and `test-capture` do.

- `normal_edges` (required): a workspace member's `[dependencies]` or
  `[build-dependencies]` entry, or one in a `[target.<target>.…]` table, that
  enables a test-only feature of another workspace crate, shown on the
  manifest line that declares the dependency. Several test-only features on
  one edge are one finding. Test-fixtures, test_support and tools crates get
  no exemption, since a build from the workspace root selects them too, and
  neither does an optional dependency that only the crate's own test-only
  feature turns on. The fix is to enable the feature on a
  `[dev-dependencies]` entry instead; or, where the crate's own test-only
  code needs it, to gate that code behind a feature of the crate that
  forwards it, such as `test-support = ["b/test-support"]`, which also turns
  `b` on if it is optional, and which its dependents enable from their
  `[dev-dependencies]`; or, if production code needs what it gates, to take
  that code out from behind the feature.

The edges are the ones `cargo metadata` reports, so a feature a member's
`b.workspace = true` inherits from the root manifest's
`[workspace.dependencies]` entry counts as the member's own, and is shown on
the member's line. Allowed:

- a `[dev-dependencies]` entry, in a target's table too, which only tests,
  examples and benchmarks build with; Cargo's feature resolver keeps its
  features out of other builds;
- a crate's own feature that forwards one, such as `test-hooks =
  ["pplx-space-test-hooks/test-hooks"]`: it is not an edge, and is on only
  when something enables that feature;
- a feature of a package outside the workspace, whatever its name.

Not checked: a workspace crate whose `default` feature enables a test-only
feature, which every edge with default features then turns on, and a
non-test feature of a member that forwards to one (`k8s =
["b/test-support"]`). Neither happens today. The Bazel release graph tests
check the resolved features of the crates in the images rather than the
manifest edges. A test-only feature whose name does not start with
`test-` is not checked either. `conformance` in
`pplx-space-credential-provider-proto`, a suite for broker implementations
to run, is not a test-only feature of SPACE's own tests.

There is no baseline table and no exception list: no edge enabled a
test-only feature when the rule was added, so a finding is fixed, not
listed. `tests/repository.rs` fails if the table is removed or its mode
lowered, since without `[rules.test_features]` the rule checks nothing.

## Must finish

A future runs only while it is awaited, so a timeout, a `select!` or an early
return can stop a call partway. `must_finish` asks for the guard of
[`pplx-space-must-finish`](../../l10_foundation/must/finish/README.md) in the
future a call returns. It reads the sources of every workspace member.

It judges each `pub` method of an inherent impl, and each method of a `pub`
trait, that takes `self` by value. In the directories of `free_calls_in` in
[`ARCHITECTURE.toml`](../../../ARCHITECTURE.toml) it also judges each such
method that returns `Self`, and each `pub` free function. `guarded_calls` fails one of these that is an
`async fn`, or that returns `impl Future`, `dyn Future`,
`BoxFuture` or a future of the crate with no `MustFinish` field. Return
`Guarded<_, Policy>`, or such a future with the field, from a plain `fn`: a
guard in `self` can be let go during the call, and one made inside an `async
fn` does not exist before the first poll. `drop_sweeps` fails a policy that the
crate's code names and that no `drop_sweep!` in its `src/` or `tests/` names.

[`must-finish-allowlist.toml`](../../../must-finish-allowlist.toml) lists the
calls that are not guarded yet, one `[[allow]]` entry each, with the file, the
function path inside it, the line when listed, the crate, what a drop would
leave behind, the owning area and a planned fix date. Entries match on file and
function, not on the line; the date is not enforced.

- `stale_entries` fails an entry whose call is guarded or gone.
- `no_new_entries` fails an entry that the base branch's list lacks
  (`--base-must-finish`). A renamed file keeps its entries: change their
  `file`. While the base `ARCHITECTURE.toml` has no `[rules.must_finish]`, the
  list is being made and nothing is compared.
- `policy_changed` fails a tree that removes the table, or a directory of
  `free_calls_in` that no listed one covers. A crate moved out of them needs
  its new directory listed.

Outside `free_calls_in` the rule does not judge a free function, or a method
that does not take `self` by value, even one that returns `Self`. In those
directories it does not judge a method that neither takes `self` by value nor
returns `Self`. Anywhere, it does not judge `pub(crate)` calls, calls a macro
writes, or a future behind a type alias. It
does not check that a sweep is compiled, or that a call does not let its guard
go early. `scripts/move_crates.py` does not rewrite the list.

### Callers

A guard in the future does not stop a caller from dropping it. `caller_drops`
fails a call of a listed or `Guarded` function whose future is given to a
timeout, polled in a `select!` or `try_join!`, stored in a struct, never
awaited, or inside an `async` block handed to a function that is not known to
run it to its end. Awaiting it, spawning it, `block_on` and returning it are
quiet, and so is a free function that only awaits the block it is given. It
reads tests too.

`must-finish-allowlist.toml` has two more parts for these. One entry allows
one call, named by `file`, `function` and `callee`.

- `[[unfinished_caller]]`: the calls from before the rule, with `line`,
  `owner` and `fix_by`. It only shrinks, as `[[allow]]` does.
- `[[allow_caller]]`: a drop that a test makes on purpose, with a `reason`.
  Production code cannot use it. It only shrinks too: the change that brings
  the rule seeds it.

The rule has no type information, so it misses calls. It counts a method call
only when a declaration or a return type says what the receiver is: not one from
a generic function, a tuple, a collection or a closure parameter. It does not
see a call a macro writes, a future that arrives as a parameter or through a
field, or what a function other than a free one does with a block it is given.
It does not follow control flow: a `&mut` future that a `select!` in a loop
runs to its end is still reported.

Three more limits:

- A future moved into an `async` block or a closure counts as finished where the
  body awaits it, so a drop of that block or closure is not reported.
- A file has one map of imported names. A `use` of the file wins over one of a
  module inside it, so that module's code reads the name as the file's import
  does; of two sibling modules, the first wins. A name the file does not import
  but defines still reads as a nested module's import of it.
- A type is its crate and name, not its module: two types of one name in a crate
  are one, so a call on either can be reported for the other.

A last part, `[[unseen_call]]`, records production method calls of a listed
function that the rule cannot resolve: the calls it misses today, by `file`,
`function` and `callee`, matched on the method name. The growth step
(`--base-must-finish`) fails an entry the base lacks, and `stale_entries` fails
one whose call is gone or now resolved. The list was seeded from the
[`dropped_must_finish`](../../../lints/dropped_must_finish/README.md) lint's
view of the types on Linux with default features. archcheck cannot detect a
new miss: it only stops this list from growing. The list leaves out test code,
path calls such as `Type::method(x)` and calls inside `macro_rules!`.

## Configuration and modes

Each behaviour has a `mode`: `advisory` findings are reported, `required` ones
also fail the check. Unknown keys, sections or modes, a missing file, bad TOML,
an invalid regex, glob or instance name, an empty `patterns` or `include`
list, a layer name that is not one of the seven, a package listed twice in
`unmoved` or in one `store_users`, `coordinator_users` or `allowed_edges` list or in a
`[rules.layers.storage]` list, a package listed twice in `protocols` or
`storage_handles` or in two
`[rules.layers.domain_fences]` families, an empty `drivers`, a baseline table
for an instance or layers check that is not configured, a state configuration
or declaration that can't be read (see [State ownership](#state-ownership)),
and a failing `cargo metadata` exit 2. So does a `--base-baseline`,
`--renames` or `--base-architecture` that can't be read, or one combined with
`--write-baseline`, and `--renames` input that is not git's (see [Renamed
files](#renamed-files)).

A behaviour is required from the day it lands, and a baseline only shrinks: a
pull request adds no entry and raises no cap, and stale entries are removed. A
rule that can't meet that is removed rather than left advisory. Three
behaviours stay advisory because they are notices, not checks:
`crate_names.policy_changed` and `layers.policy_changed` report a policy edit
for review, and `layers.state.pending` is how a new table lands, declared
before its migration (see [State ownership](#state-ownership)).

## Baseline

Each table maps a repository-relative path to its cap, the count it had when
listed: under `[pattern_ratchet.<instance>]`, each production file outside the
instance's allowed paths with a matching line, with its count of matching
lines. `[layers.<check>]` maps a package name to the packages it
depends on against the check instead, or for `codec_features` the
`<package>/<feature>` entries it enables (see [Layers](#layers)),
`[layers.unowned]` a database namespace to its tables without an owner (see
[State ownership](#state-ownership)), and
`[crate_names]`, written last, a package name to its member path (see
[Crate names](#crate-names)). Entries should only be
removed or lowered.

`cargo arch --write-baseline` rewrites `architecture-baseline.toml` from its
entries and the tree. An entry still in violation gets its current count as
its cap: under `[pattern_ratchet.<instance>]`, a file outside the allowed paths
that still has a matching line. The other entries are removed. It never adds an
entry, or a `[pattern_ratchet.<instance>]` table the file lacks
(`[crate_names]` is always written and, with the layers rule configured, so is
each `[layers.<check>]` table, empty if the file had none; for `[crate_names]`
and the layers tables, which list no entries to paste, see [Crate
names](#crate-names) and [Layers](#layers)). It prints `not added: <path> (N
code lines matching the <instance> patterns); …` for each matching file
without an entry instead, then, after its summary line, the entries they would
need, as TOML, one block per table, each after a comment saying where it goes.
For a table the file has, the block has no header and its comment says to add
the entries inside that table, below its header: pasted at the end of the file,
they would land in whichever table comes last. For a table the file lacks, the
block starts with the table's header and goes at the end of the file. Fix the
file: move the code into the allowed paths. Entries added by hand belong only
in the pull request that adds their instance to `ARCHITECTURE.toml` (see
adding an instance, above), or move a listed file's entry with a rename git
detects (see [Renamed files](#renamed-files)); anywhere else, `no_new_entries`
fails them. Raised caps are written too, and `no_raised_caps` reports each of
them. It reads the existing file with the strict parser, so a missing or
invalid baseline exits 2: it can't create one from scratch.

`cargo arch --write-baseline=<table>`, with `<table>` `crate_names`,
`pattern_ratchet.<instance>` for a configured instance or
`layers.<check>` with the layers rule configured, does
the same for that
table alone and keeps every other table as the existing baseline has it,
printing only that table's `not added` lines and entries. Use it when adding
or changing one rule, so that other tables are left alone. If the file has no
`[pattern_ratchet.<instance>]` table for it, the table is not created and the
file is left alone (see adding an
instance, above). Other tables come out byte-identical if the file is in
generated form (as written by archcheck); hand-added comments, quoting or key
order are normalized. As for the unscoped form, the existing baseline must
exist and pass the checks `cargo arch` makes, including that every
`[pattern_ratchet.<instance>]` table names a configured instance; otherwise, as
for an unknown table, it exits 2 and leaves the file alone. The table is only
taken after `=`: `--write-baseline` alone is always the unscoped write, and an
argument after it that is not a flag is a usage error.

The inventory walks the filesystem, so untracked `.rs` files under `src/` are
counted too: check `git status` before `--write-baseline`.

## In CI

On pull requests and in the merge queue, the Rust clippy job in
[`bazel-rust-static-ci.yml`](../../../.github/workflows/bazel-rust-static-ci.yml)
runs archcheck (`//bazel:archcheck_runner`) with the arguments
[`archcheck_base.sh`](../../../bazel/archcheck_base.sh) passes to `cargo
arch --base-baseline <file> --renames <file> --base-architecture <file>
--base-must-finish <file>`. The
files are the baseline, `ARCHITECTURE.toml` and the must-finish list of a base
commit, or an empty
file for one the base lacks, and the renames git detects from that base to
`HEAD` (`git diff -z --name-status --find-renames -l20000 --diff-filter=R`).

- On a pull request, the base is the synthetic merge's first parent, the base
  branch. The report is rdjson (`--format rdjson`), passed to
  [reviewdog](https://github.com/reviewdog/reviewdog) with
  `-reporter=github-pr-annotations`, as below.
- In a merge group, the base is the group's `base_sha`, so a pull request
  whose last pull request run compared with an older base is compared again
  as it will merge. The report is text in the job's log, without reviewdog,
  and a required finding fails the job. A merge group whose trees a passing
  pull request run already checked reuses that run (see
  [`merge-queue-ci.yml`](../../../.github/workflows/merge-queue-ci.yml)).

`no_new_entries` of [`must_finish`](#must-finish) runs only in this step, so a
push to `main` checks no growth; the hermetic `//bazel:repo_structure_test`
checks everything else. Unlike the other comparisons, it fails the step in CI
when the base or one of its two files cannot be read; locally it warns and is
skipped.

To run it locally, commit your changes and run `bash bazel/archcheck_base.sh`
from the repository root. It compares with `git merge-base HEAD origin/main`
and takes the renames from that commit to `HEAD`, so uncommitted ones are not
seen. A base
that is not an ancestor of `HEAD` skips the base comparisons, with a warning.
The recipe in [Renamed files](#renamed-files) compares the tip of `main` with
the working tree instead.

If git can't list the renames, the step warns and runs without `--renames`, so
a moved entry counts as new; so does a rename git does not detect. If git skips
rename detection because more files were added and deleted than `-l` allows,
the step turns git's warning into a workflow warning, and moved entries count
as new too. If the base can't be resolved, the step warns and runs without any
of the flags: the `no_new_entries` and `no_raised_caps` behaviours,
`crate_names.policy_changed`, `layers.policy_changed` and `layers.placement`'s
check for new or changed `unmoved` entries are skipped, and
`crate_names.no_new` allows only the bootstrap entries. Each finding is a
diagnostic with code `<rule>.<behaviour>`, or `<rule>.<instance>.<behaviour>`
for a rule with instances, with the path exactly as it is. A new catch-all
crate points at the `name =` line of its `Cargo.toml`, and a new entry, a
raised cap, a stale entry for a deleted file and a stale `[crate_names]` entry
at the entry's line in the baseline. `layers` findings point at a crate's `name
=` line (`placement`, `layout`), the manifest line declaring a dependency (an
edge), the entry's line in `ARCHITECTURE.toml` (a new or changed `unmoved`
entry, `stale_entries`, `policy_changed`), the edge's line in the baseline
or, for a codec facade's source findings, line 1 of the source file.
`test_features` findings point at the manifest line declaring the edge.
`pattern_ratchet`'s `no_crossing`, `listed_no_growth` and shrank
`stale_entries` findings point at the file's first matching line; one for a
file with no matches left, at its line 1. Required findings are `ERROR`,
advisory ones `WARNING`.

- `-filter-mode=file` reports advisory findings in the files the pull request
  changes, so one on a line of the baseline shows only when the baseline
  changes.
- `-filter-mode=nofilter` reports every advisory finding when the pull request
  changes `ARCHITECTURE.toml`, the baseline, the root `Cargo.toml` or anything
  under `crates/tools/archcheck/` (by old or new name), or when its file list
  can't be read in full.
- reviewdog fails once it has written 10 annotations, whatever their severity.
  So advisory findings get one run that never fails the step, and required
  findings a second run with `-fail-level=error` that does. That run always
  uses `nofilter`: with `file`, a required finding on a file renamed without
  edits, or on a baseline line the pull request leaves alone, such as a
  deleted file's stale entry, would be dropped and the job would pass. A
  required finding already on the base branch fails it too, as
  `tests/repository.rs` fails every pull request's tests then.

A required finding, such as a new catch-all crate's on its own `Cargo.toml`,
is annotated wherever it is, and its `ERROR` fails the job, including for a
listed crate that is only a path dependency, moved without editing its
manifest.

Only advisory annotations are filtered. Once a behaviour is `required`,
`tests/repository.rs` also fails on any required finding anywhere in the
tree.

## Adding a rule

A new instance of `pattern_ratchet` is configuration, not a new rule (see
above). For a new kind of check:

1. Add a module under `src/rules/`. A rule that caps a count per file in a
   baseline table, as `pattern_ratchet` does, implements `CountRule`
   (`src/rules/ratchet.rs`): one `CountRatchet` per table, whose `measure`
   gives a violating file's count and the line findings about it point at, and
   whose wording the findings and `not added` lines are built from. The five
   behaviours, finding locations, the comparisons with the base branch's copy,
   renamed files, the skip lines, and `--write-baseline` (update or remove,
   never add) come with it. Any other check implements `Rule`; if it has a
   baseline table, it also implements `Rule::tables`, without which the
   baseline's table is rejected as naming no instance, and
   `Rule::update_baseline`, which never adds an entry; if it compares with the
   base branch's copy, `Rule::baseline_rule`, `Rule::skipped` and
   `Rule::base_comparisons` too: without `Rule::baseline_rule`, a table
   `Baseline::load_base` does not read gets skip lines, not exit 2.
2. Add its configuration to `RulesConfig` in `src/config.rs`, with one
   `BehaviourConfig` per behaviour, and its table to `ARCHITECTURE.toml`.
3. For a rule with a baseline table, in `src/baseline.rs`:
   - add a `#[serde(default)]` field to `BaselineFile`, read into the tables
     in `Baseline::from_file` under the rule's name (`BaselineFile` denies
     unknown fields, so a table it does not know makes the next check exit
     2);
   - read the rule's own key from the parsed document in
     `Baseline::load_base`, on its own, as for `pattern_ratchet`, and record
     the rule as read; a registered rule that is not read makes every
     `--base-baseline` run whose base copy is TOML exit 2;
   - describe the table in the generated header, `HEADER`.
4. Register it in `rules::registered()` and add test cases to `tests/cli.rs`.
