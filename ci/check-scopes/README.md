# Check scopes

No workflow reads these scopes or runs `ci/scripts/check-needed.sh` any
more: the Bazel lanes that replaced Common CI and Rust Static CI rely on
BuildBuddy's cache, and Pull CI skips its host-runner lanes with
`.github/actions/bazel-diff-gate`. `check-needed.sh`, its test and
`ci/scripts/run-rust-checks.sh` still read the scopes. The rules below say
what `check-needed.sh` decides when someone runs it.

Given a base, `check-needed.sh` reports a check as needed only when the
change touches something the check reads. With no base, or when it cannot
decide, it reports the check as needed.

Given a pull request head, it treats GitHub's synthetic merge against its
first parent as the change. Without one, it compares `HEAD` with the base,
tree to tree. The legacy jobs used the first form for Pull CI and the second,
with the merge group's `base_sha`, for the merge queue.

## Files

- `<scope>.skip` lists the paths the check never reads. The check skips only
  when every changed path matches one of them. A path missing from the list
  makes the check run, so an omission costs time, never coverage.
- `<scope>.run` lists the only paths the check reads, and the check runs when
  a changed path matches one of them. Use it only for a check whose inputs
  are self-contained: today, the Go shim and the admin console.
- `run-all.txt` lists paths that make every check run: the workflows, the CI
  scripts, these files and the CI image's inputs.
- The scope `always`, used by the two documentation jobs, has no file: those
  checks run for every change.

A scope file without patterns, or a missing `run-all.txt`, fails the check
instead of skipping it, and anything else the script cannot decide runs it.

Patterns are shell globs matched against the whole repository path, where
`*` also matches `/`. A line starting with `!` re-includes paths an earlier
line matched; the last matching line wins. In the Kind path lists
(`ci/kind-*-paths.txt`), `*` stays within a directory instead, so write
directory entries as `dir/**`, which means the same in both kinds of list.
Their `!` lines exclude paths from every other line, wherever they stand.

## Adding an entry

Add a `.skip` entry only for a path the check provably does not read: name
the code or test that would read it, or confirm that none does. For
`rust.skip`, also confirm that archcheck does not read the path, because
Main CI never runs archcheck to catch a wrong entry.
