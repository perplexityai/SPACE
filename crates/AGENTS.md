# `crates/`

Every workspace crate is in one of these directories, and the directory is
its layer. Each directory's `AGENTS.md` gives its rules.

| Directory | Holds | Its test |
|---|---|---|
| `l50_app` | thin `main`s: a binary per service or CLI | Is this only the seam between a process and a library? |
| `l40_api` | services, the libraries they share, and clients | Does it decide what happens when a request, tick or job arrives? |
| `l30_storage` | stores, and coordinators across them | Does it read and write one owner's tables or objects, or keep several stores' rows consistent in one transaction? |
| `l20_domain` | SPACE types, their rules and wire schemas | Does it say what a SPACE thing is, or how it is written on the wire, without doing anything? |
| `l10_foundation` | building blocks that name nothing SPACE-specific | Could another project use it unchanged? |
| `test_support` | test doubles and fixtures | Do only tests use it, and more than one crate's? |
| `tools` | repository tools | Does it run only in development or CI, and does nothing need it? |

The first five are a stack: a dependency points down it. The rules are
about normal and build dependencies: tests (`[dev-dependencies]`) may use the
crate's own layer, the layers below it and `test_support`, and may open a
database.

## Placing code

Code that one crate uses stays in that crate, when that crate's layer may
hold it. For something a second crate needs, or a capability worth a crate
of its own, first look for the crate that owns the concept. Otherwise it
goes in the directory whose test it passes. Where two seem to fit, or none
does, read each directory's "Does not belong" list before choosing. Code
that still fits nowhere is probably two things: split it.

Apply the tests to each part of new shared code, not to the first draft as a
whole. A draft often mixes a mechanism with what its first caller brings:
SPACE names (a metric, a key prefix, an environment variable, a route), a
backend, and policy (a mode, what an error means, how a refusal is shown).
Each part goes in the lowest directory whose test it passes, and no type or
branch in the mechanism lists its callers. Names and policy that several
callers share are a part too; the rest stays with its caller. A dependency
of the draft does not place a part: ask whether that part needs it.

For a part that lands in `l10_foundation` and needs a database, Redis or
object storage: the code that calls the driver, with any script or statement
that has to run in the backend, is a storage helper, as that directory's
file says; the logic that uses it defines a trait for the operations it
needs and names no backend. A store implements the trait, and the store, or
a crate it lists as a user, passes the implementation in.
`pplx-space-rollout-queue` is an example: a Foundation crate whose traits
two stores implement. A crate built this way needs no `store_users` entry,
and its tests need no backend. A part that lands in `l40_api` uses a store
as that directory's file says.

Tools that run only in development or CI and that nothing depends on go in
`tools`, whatever they hold. What a fixture writes decides where it goes: a
fixture that writes one area's rows or objects, for tests outside the crate
that owns them, goes in that area's test-fixtures crate, at
`<area>/test/fixtures` named `pplx-space-<area>-test-fixtures` in the owning
crate's layer, which archcheck checks as test support; a fixture only the
owning crate's tests use stays in those tests; test doubles and fixtures that
several crates' tests share and that are not one area's rows or objects go in
`test_support`, which no production binary links.
`pplx-space-db-test-fixtures` stays there for the database setup every area's
tests use; the row helpers it also holds are there already and are not
precedent for adding more.
A new crate in the stack needs no second consumer: a clear capability and a
simpler host are reason enough.

## Adding or moving a crate

- Path: the package name without `pplx-space-`, split on `-`, below the
  layer directory: `pplx-space-sbx-mgr-client` is `l40_api/sbx/mgr/client`.
  Where another crate's path would nest inside it, the crate sits one
  directory lower, as `pplx-space-sbx-mgr` does at `l40_api/sbx/mgr/server`.
  A coordinator never does: it stays at `<area>/coordinator`.
- Area: give a service's crates one area path in every layer, as
  sandbox-manager has `sbx/mgr/protocol`, `sbx/mgr/store`, `sbx/mgr/server`,
  `sbx/mgr/client` and `sbx/mgr/svc`.
- Name: say what the crate does. archcheck's `crate_names` rule rejects a
  new `common`, `shared`, `util`, `utils`, `helper`, `helpers`, `misc` or
  `core` in a package or library name.
- Check: run `cargo arch`. "Adding a crate, a store user or an exception" in
  `crates/tools/archcheck/README.md` lists the `ARCHITECTURE.toml` entries
  each needs.
