# SPACE — Agent Instructions

SPACE is an open-source sandbox platform built on Firecracker microVMs and
licensed under the Apache License, Version 2.0. Keep this file to
repository-wide contracts; task procedures belong in the matching skill,
localized `AGENTS.md`, or maintained runbook.

## Sources of truth

Start with `docs/architecture.md` for the system overview and the owning
crate's documentation for detailed contracts. Setup and first-use guidance
live in `docs/installation.md` and `docs/first-sandbox.md`.

The hosted guide publishes the pages listed in `docs/book/SUMMARY.md` after
they merge. Add each new top-level `docs/*.md` page there, or list it in
`UNPUBLISHED` in `docs/book/build.py` with a reason.

Some documents predate current code. Treat divergence as a finding to resolve,
not automatic proof that the document is stale. Localized `AGENTS.md` files add
constraints for their subtrees.

Every workspace crate has a layer. A new or moved crate lives in its layer's
directory under `crates/`, whose `AGENTS.md` says what belongs there and what
it may depend on; `crates/AGENTS.md` says how to choose the layer. archcheck's
`layers` rule (`cargo arch`, `crates/tools/archcheck/README.md`) enforces
placement and dependency direction.

Bazel rules, `BUILD.bazel` conventions, cross-platform tool selection, RBE
hermeticity, and Bazel CI workflow contracts live in `bazel/AGENTS.md`.

Repository skills live under `.agents/plugins/pplx-space/skills/` and are
exposed through `.agents/skills/` and `.claude/skills/`. Load a skill only when
its description matches the task.

## Repository contracts

- Never run `git merge`. Advance with `git pull --ff-only` or rebase.
- Write pull request descriptions from `.github/pull_request_template.md` and
  the rules under "Submit a pull request" in `CONTRIBUTING.md`. GitHub fills in
  the template only in its web form.
- Route database operations through the owning storage layer. The
  `space-data-store-development` skill defines the store boundary and guarded
  transition exceptions.
- Store a config, spec or policy as one typed JSON document column (`JSONB` on
  PostgreSQL), not one column per setting. A new setting is a new struct
  field, not a migration. The `space-data-store-development` skill gives the
  rule and its limits.
- Existing validators and CI guards are the enforcement source. Do not restate
  their implementation in agent instructions.

## Mixed-version safety

Assume old and new versions coexist during deploys and rollbacks. For schema,
protocol, metric, recovery, or automatic-behavior changes, explain in the PR
how both versions remain compatible, including persisted and in-flight state,
and what rollback actually executes or requires. Add focused compatibility
evidence; current-version tests and the existence of down SQL are not enough.

Do not remove compatibility until prerequisite releases are deployed and the
rollback target no longer needs it. Merged is not deployed; prerequisites in
the same release do not count. If that cannot be verified, stop and request
maintainer confirmation before recommending merge. Stage new customer-affecting
automation behind a default-off switch unless a maintainer approves otherwise.

## Boundary review

Treat protobuf/RPC, persisted-state, and migration changes as expensive to
reverse, including semantic changes without schema edits. Before requesting
review, explain the invariant, why the boundary must change, one concrete
before/after example, and the rollout and recovery plan. Distinguish binary
rollback from schema/data reversal and state which guarantees hold at each
independently deployable step.

Reviewers must raise specific unanswered safety questions, not request
redundant prose. Passing CI or AI review does not replace a boundary-owning
human's understanding of the change. Resolve uncertainty through clarification
or a walkthrough before recommending merge.

## Public-safe reproductions

Treat this repository as upstream when investigating a problem from a private
incident, dataset, or deployment. Establish a
[minimal, reproducible example](https://stackoverflow.com/help/minimal-reproducible-example)
using synthetic inputs and generic local configuration before adding evidence to this public
checkout. Keep credentials, raw logs, payloads, dumps, and private operational
values outside it. Use synthetic service names and endpoints; omit private
telemetry and tracker links. Fixtures, filenames, snapshots, comments, and
documentation must all be safe to publish.

Preserve the formats, relationships, and behavior needed to trigger the same
failure. Verify it before the fix and rerun it afterward; reuse existing coverage
or a disposable reproduction where appropriate under the
[space-code-quality test policy](.agents/plugins/pplx-space/skills/space-code-quality/SKILL.md#tests).
If the failure cannot be reproduced without private dependencies, report that
limitation without copying private material or claiming a synthetic test proves the fix.

Install the repository pre-commit hook as described in
[CONTRIBUTING.md](CONTRIBUTING.md#before-your-first-commit) before committing;
do not bypass it to commit credentials. Before committing, follow the
[space-public-review skill](.agents/plugins/pplx-space/skills/space-public-review/SKILL.md)
on the staged change and resolve confirmed disclosures. Report unresolved questions and
coverage gaps. Explain the generic failure and evidence in public commit and PR
text; keep deployment-specific values in private caller configuration.

## Operational safety

Treat live SPACE infrastructure as production-sensitive. Prefer read-only
inspection and normal reconciliation. Destructive operations require explicit
approval from a cluster administrator who understands the exact target, blast
radius, rollback, and verification plan. The `space-infrastructure` skill,
when the deployment supplies it, or the deployment's administration runbook
otherwise, owns the execution requirements.

## Completion boundary

Carry authorized implementation through appropriate validation and task-owned
fixture cleanup, then complete any requested commit, push, and PR update.
Disposable test resources may be created and cleaned within that authorized
scope; verify ownership and follow the harness's account and cleanup guards.
Local-dev tests can use real AWS resources. This does not authorize live
infrastructure changes or shared-cache pruning. Report a concrete blocker when
further progress requires permission or an external change.

## Validation

New smoke tests against a SPACE deployment (Kind or deployed) are always typed
Python `space_smoke` scenarios; existing untyped smoke tests may be maintained in
place. The `space-validation` smoke-testing reference owns the authoring rules,
and the `space-code-quality` test-economy reference owns the reviewer stop rule.

Choose checks that prove the affected behavior. Documentation-only changes do
not require workspace code checks. Dependency skips are not final evidence when
the required services can be started. Use `space-validation` when the correct
environment or evidence tier is not obvious.

CI builds and tests through Bazel; the required check is `space-pull-ci`.
Reproduce a CI lane with the commands in `bazel/AGENTS.md` ("Common commands")
or, for Kind, "Running locally" in `bazel/systemtest/README.md`. Where a new
check or test belongs is in `bazel/AGENTS.md` too.

## Stable architecture

- Firecracker microVMs provide sandbox isolation.
- gRPC is the inter-service protocol; Unix domain sockets serve node-local
  communication.
- btrfs copy-on-write provides fast sandbox rootfs creation.
- PostgreSQL is the control-plane desired-state store; SQLite stores selected
  on-node state such as template-manager data.
- Mutations persist intent and enqueue node reconciliation. The cluster
  controller drains triggers; periodic node reconciliation is the correctness
  backstop.
- Applicable node-to-node calls use `SPACE_INTERNAL_TOKEN` bearer
  authentication. Cluster Kubernetes authentication may disable static
  fallback; follow the owning chart and runbook.

## Sandbox lifecycle vocabulary

- `create` / `delete`: create or delete a sandbox.
- `stop` / `start`: stop or start without implying snapshot persistence.
- `pause` / `resume`: keep the Firecracker VM resident in memory.
- `suspend` / `restore`: persist VM memory and state, release worker resources,
  and later restore the snapshot.
- `wake`: intentionally accept any valid start, resume, or restore path.

ECW/E2B-compatible `pause` maps to SPACE `suspend`, and ECW `resume` maps to
SPACE `restore`. Do not rewrite ECW lifecycle handlers to SPACE pause/resume or
generic wake semantics.

## Instruction maintenance

`AGENTS.md` is canonical; `CLAUDE.md` is its symlink. Keep the root plus the
largest localized instruction chain below Codex's 32 KiB project-document
budget. Put conditional detail in skills, their references, or existing
runbooks. Plugin packaging rules live in `.agents/plugins/AGENTS.md`.
