# dropped_must_finish

An advisory [dylint](https://github.com/trailofbits/dylint) lint. It reports a
future that holds a `MustFinish` (`pplx-space-must-finish`) when it is given to
`tokio::time::timeout`, `timeout_at`, `drop` or a `select!` branch. It reads
types, so it sees method calls that archcheck's `must_finish` rule cannot
resolve.

The Pull CI job `dropped-must-finish-lint (advisory)` runs `run.sh`. It is not
part of the required `space-pull-ci` check, and it prints how long the lint ran.
It restores `cargo-dylint`, `dylint-link` and the downloaded crates from caches
that Main CI saves. It caches no build or lint output, so each run compiles the
workspace.

## Limits

- It sees the type at the call site: a future wrapped in another `async` block,
  a `dyn Future`, or one kept in a collection is not reported.
- It reports only the sinks above, not an early return or an aborted task.
- It does not follow awaits: a `drop` of a future that was already run to its
  end through `&mut` is reported too, and needs the `allow` below.
- A test that drops such a future on purpose needs
  `#[allow(unknown_lints, dropped_must_finish)]` with the reason.
- It is its own workspace with its own `Cargo.lock` on a pinned nightly. No
  product build compiles it, and the dependency vetting check does not read it.

## Making it required

All of these, before 2027-01-22:

- red on the reintroduced drop it was written for;
- no false findings;
- fast enough for every pull request;
- five or more days of CI without a flaky failure.
