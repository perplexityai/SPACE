# Tenant identity: design

**Status: draft.** The design for the
[tenant identity RFC](../rfcs/2026-12-07-tenant-identity.md). The RFC fixes the
end state. This document says how SPACE gets there, phase by phase, and how
each workload that keys on the organization today moves to the tenant.

## Overview

### Phase 1 and the end state

Phase 1 adds only this. Nothing reads the column yet, and the credential
manager and key broker do not change:

```mermaid
flowchart LR
    caller["Caller"] -- "x-api-key + x-tenant-id" --> ingress["space-api ingress"]
    ingress -- "Named: the UUID; Unset: NULL" --> sandboxes["sandboxes.tenant_id"]
```

In the end state every owned row carries the tenant, and the credential
manager names the tenant to the key broker by the row's `tenant_id` in place
of today's `COALESCE(upstream_org_id, organizations.id)`:

```mermaid
flowchart LR
    caller["Caller"] -- "x-api-key + x-tenant-id" --> ingress["space-api / data plane ingress"]
    ingress -- "Named: the UUID; Unset: NULL" --> rows["Owned rows<br/>sandboxes, templates, node_groups, ..."]
    ingress -- "tenant_id" --> limits["Rate limits and quotas<br/>(keyed by tenant)"]
    rows -- "the sandbox's tenant_id" --> credmgr["Credential manager"]
    credmgr -- "which tenant's key: tenant_id" --> broker["Key broker"]
    settings["tenant_settings<br/>BYOK on/off, snapshot URI, custom quotas"] --> ingress
```

- The API key says which caller it is. `x-tenant-id` says which tenant the
  request is for. The caller is fully trusted: it authenticates end users and
  assigns requests to tenants, and SPACE runs no tenant checks.
- A request with no `x-tenant-id` is `Tenant::Unset`, stored as NULL. NULL
  never equals anything, so Unset callers never share a tenant. Sending the
  nil UUID is a 400. The
  types are in the RFC's "Types" section.
- `tenant_id uuid` is the owner column on every owned row. There is no
  tenants table and no registry. API keys carry no tenant, and the actor on
  operations and audit records is the API key ID.
- Child rows (forks, restores, snapshots, archives, releases) take the tenant
  from their parent row. Writers set `tenant_id` at insert and never update
  it; the database does not enforce this.
- Dedicated capacity is a `node_groups` row with that `tenant_id`. BYOK on/off,
  the snapshot base URI and custom quotas are an optional `tenant_settings`
  row keyed by tenant ID; no row means defaults.
- The federated org, user and grant headers, `organizations`, `users`,
  `sessions`, console login, the organization hierarchy and the federated
  owner tables are gone.

### Principles for the migration

- **Start with sandboxes.** Phase 1 tags `sandboxes` and nothing else. Other
  tables follow once the header is in use.
- **No backfill up front.** New rows get `tenant_id`. Existing rows keep working
  through `org_id` until they are deleted or until the drop phase decides what
  to do with what is left.
- **No checks on the tenant.** Ingress parses the header as a UUID and nothing
  more. There is no per-key allowlist, no comparison with the row's
  organization and no alias for the federated org header.
- **Schema and code ship separately.** The migration isolation guard requires a
  change with migrations to carry no runtime code, so each phase is a migration
  PR followed by a code PR.
- **Drops follow the Dec 2 precedent.** Code stops using a table, the release
  that stopped using it becomes the rollback floor, then foreign keys are
  dropped, then the table.

### Phases

| Phase | What ships | Reads move? | Reversible |
| --- | --- | --- | --- |
| 1. Sandboxes | `tenant_id uuid` on `sandboxes`; `require_tenant` at ingress; sandbox creates write it | No | Yes: drop the column, stop reading the header |
| 2. Other tables | `tenant_id` on `templates`, `node_groups`, child and request tables; `tenant_settings` | No | Yes |
| 3. Switch | Settle NULL rows, `NOT NULL` once every writer sets it, readers use `tenant_id`; writers keep `org_id`; broker takes workload identity plus tenant | Yes | Only to the release that sets `tenant_id` everywhere, declared the rollback floor before `NOT NULL` |
| 4. Drop | Federated headers, `org_id` columns, then organization, user and federated tables | n/a | Only to an empty schema |

The BYOK key tables move last, after storage vending, and after a dry run of
every DEK unwrap and every stored credential's `Decrypt` through `tenant_id`
comes back clean. The RFC lists the four gates on the switch.

Phase 1 is [#3028](https://github.com/perplexityai/SPACE/pull/3028) (the column) and [#3189](https://github.com/perplexityai/SPACE/pull/3189)
(the `pplx-space-tenant` types, the `require_tenant` layer and the sandbox
writers). It writes the native-create payload tenant only behind
`SPACE_NATIVE_CREATE_TENANT_ID_ENABLED`, which is turned on once every
executor reads the field. It does not touch the idempotency fingerprint; the
record's tenant arrives with phase 2.

## How each workload is covered

Each workload below says what it keys on today, what it keys on in the end
state, which phase moves it and what stays the caller's job. Until its phase
lands, a workload keeps keying on the API key's organization, so a caller
keeps sending the federated headers until every workload it depends on has
moved.

### Billing and usage

- **Today.** SPACE meters nothing and exports no usage. Callers bill on their
  own IDs: Computer on the Perplexity organization, API platform on
  `api_org_id`, a random UUID used as the Metronome alias.
- **End state.** Usage SPACE reports (sandbox lifetimes, sizes, operations)
  carries `tenant_id`. The caller maps the tenant to its billing account.
  SPACE stores no billing accounts.
- **How it moves.** Nothing changes in SPACE until a usage feed exists. Phase 1
  already gives every new sandbox its tenant, so a feed built later can group
  by `sandboxes.tenant_id` with no further migration.
- **Caller's job.** Send the same tenant ID it bills on, and one ID per
  customer across callers.

### Request-rate limits

- **Today.** One cluster-wide bucket per endpoint; nothing per customer.
  SPACE#2987, which proposed checking before authentication, is closed.
- **End state.** A per-tenant bucket keyed by `x-tenant-id`, with limits from
  `tenant_settings` and a default for tenants with no row. Unset gets
  its own limit, so traffic without the header cannot starve tagged tenants.
- **How it moves.** The limiter runs after key authentication, where the
  tenant is already in the request extensions from phase 1. The cluster-wide
  buckets (#3025 to #3030) stay in front of authentication. It needs no
  table and no column, so it can ship any time after phase 1; its limits move
  to `tenant_settings` once phase 2 creates it.
- **Caller's job.** Per-end-user rate limits inside a tenant.

### Sandbox quotas

- **Today.** `SANDBOXES_HELD` in `public_operations::quota` counts live
  sandboxes and in-flight creates per `org_id`, plus a per-user share filtered
  on `user_id`. Per-organization overrides come from `native_sandbox_limits`,
  a config map keyed by organization ID.
- **End state.** The same count keyed by `sandboxes.tenant_id` and
  `public_operations.tenant_id`, with limits from `tenant_settings`. The
  per-user share is gone.
- **How it moves.**
  - Phase 2 adds `tenant_id` to `public_operations`, and the overrides are
    copied into `tenant_settings` keyed by each organization's tenant value.
  - Phase 3 settles NULL rows, adds an index on live rows by
    `tenant_id` (`CONCURRENTLY`), and switches the count and the advisory
    lock key to the tenant.
  - Until phase 3, quotas stay per organization. A caller that stops sending
    the federated headers early puts all its tenants on one quota.
- **Caller's job.** Per-user caps inside a tenant.

### Organization-scoped templates

- **Today.** `templates.visibility` is `generic` or `org_specific`, and an
  org-specific template carries `org_id` (`org_specific_requires_owner`).
  Template builds are authorized per organization through
  `template_tenant_publication_grants` and `template_build_base_grants`, and
  admins set visibility per organization.
- **End state.** `org_specific` becomes tenant-specific: the template carries
  `tenant_id`, and only that tenant's requests see or launch it. Generic
  templates keep `tenant_id` NULL, enforced by
  `CHECK ((visibility = 'generic') = (tenant_id IS NULL))`. Releases inherit
  the template's tenant. The publication and build grants are keyed by
  `tenant_id`.
- **How it moves.**
  - Phase 2 adds `tenant_id` to `templates`, `template_releases` and the two
    grant tables. A template build writes the request's tenant. A release
    copies its template's.
  - Phase 3 backfills existing org-specific templates from their
    organization's tenant value, switches visibility and launch checks to
    `tenant_id`, and moves the admin visibility route to take a tenant UUID.
  - Until phase 3, a private template is visible to every tenant served by
    the same key's organization.
- **Admin and system templates.** Templates an admin creates, and reserved
  system templates, are owned by `clusters.managing_org_id` today. They become
  generic, with `tenant_id` NULL, and `managing_org_id` is deleted.
- **Caller's job.** Sharing a template between its own tenants. Nothing shares
  a template between organizations today, and nothing will between tenants.

### Organization-scoped node groups

- **Today.** A `node_groups` row with `org_id` NULL is shared; one with
  `org_id` set is dedicated to that organization. A dedicated group's
  `template_policy` is `default` or `restricted`
  (`node_groups_restricted_requires_org`), and placement resolves a sandbox's
  group from its organization (`node_group_placement`).
- **End state.** `node_groups.tenant_id` replaces `org_id` with the same
  rules: NULL is shared, set is dedicated, and `restricted` still requires a
  tenant. Placement matches the group's `tenant_id` against the sandbox's.
- **How it moves.**
  - Phase 2 adds the column and fills it from each dedicated group's
    organization. The writer that sets it deploys first; only then does a
    migration add `CHECK ((org_id IS NULL) = (tenant_id IS NULL))` as
    `NOT VALID` and validate it, so an older writer never has an insert
    refused.
  - Phase 3 switches placement and the admin node group routes to
    `tenant_id`. Placement already reads the sandbox row, which carries
    `tenant_id` from phase 1.
- **Caller's job.** Under full trust any key that names a tenant gets its
  dedicated capacity. Deciding which requests may name a tenant with
  dedicated capacity is the caller's job.

### BYOK and credential encryption

- **Today.**
  - `organizations.byok_enabled` turns it on at create time.
  - The key tables (`org_master_keys`, `org_branching_keys`,
    `sandbox_volume_encryption`, `credential_references`,
    `org_storage_vend_identities`) are keyed by `org_id`.
  - The broker name is `COALESCE(upstream_org_id, organizations.id)`, sent
    with a per-user sealed grant stored per sandbox. Org-scoped operations
    borrow a sibling sandbox's grant.
  - Wrapped volume DEKs bind (`organizations.id`, sandbox ID) in their
    associated data, and `Encrypt` envelopes bind (`organizations.id`, user
    UUID, purpose).
- **End state.** `tenant_settings.byok_enabled` turns it on. The key tables
  are keyed by `tenant_id`. The broker name is `tenant_id`, and SPACE
  authenticates to the broker by workload identity plus tenant, with no
  grant.
- **How it moves.**
  - Phase 2 copies `byok_enabled` into `tenant_settings` and adds
    `tenant_id` to the key tables, filled with the value the broker already
    receives, so no intermediate key is reissued.
  - Phase 3 has a dry-run tool unwrap every existing DEK and envelope through
    `tenant_id`; a clean run gates switching the credential manager. The
    grant store drops its owner joins and borrows by `tenant_id`, which needs
    nothing from the broker.
  - Before phase 4 drops `organizations` and `users`, existing material either
    keeps its legacy organization and user UUIDs on the key rows, used only to
    rebuild associated data, or is rewrapped under `tenant_id`.
  - The grant headers go once the broker accepts workload identity. That is a
    broker-side change.
  - Composite foreign keys such as `(master_key_id, org_id)` are replaced with
    `(…, tenant_id)` keys before the old ones are dropped. Key rows are never
    deleted by cascade.
- **Caller's job.** Send, for a BYOK tenant, exactly the UUID the broker knows
  it by. A different value is a different tenant whose data the first
  tenant's keys cannot read.

## Risks

- **A tail that never ages out.** Phase 3 settles NULL rows explicitly;
  nothing depends on it shrinking by itself. Unset rows are not moved to an
  organization's tenant: a caller that omits the header still reads them as
  Unset.
- **Duplicate tenant values.** `upstream_org_id` is unique only per issuer, so
  two organizations could map to one tenant. Before phase 3 adds any unique
  index or switches scoping, a read-only query first checks that every
  non-NULL `upstream_org_id` parses as a UUID, then groups by
  `COALESCE(upstream_org_id::uuid, id)` (the UUID, not the text, since case and
  spelling differ) and every collision is resolved before backfill.
- **BYOK.** A wrong `tenant_id` on a sandbox with a customer-managed key makes
  its data unreadable. The caller must send the same UUID the credential
  manager sends the broker today, and phase 3's dry-run unwrap gates the
  switch.
- **Shared org-keyed state during the move.** Until phase 3, quotas,
  idempotency, private templates and node groups are keyed by the API key's
  organization. Once a caller stops sending the federated headers, every
  tenant it serves shares them. Callers keep the federated headers until
  phase 3 has moved those readers.
- **Rollback order.** Each phase's down migration drops columns that its code
  writes, so the code is rolled back first.
- **Tenant differs from organization.** A caller may send tenant B under
  organization A. Until phase 4 writers keep `org_id`, so a rollback still
  finds the row; the switch gate reports such rows for reconciliation.
