# Tenant identity: design

**Status: draft.** The high- and low-level design for the
[tenant identity RFC](../rfcs/2026-12-07-tenant-identity.md). The RFC fixes the
end state. This document says how SPACE gets there, change by change, and how
the organization model is removed.

## High-level design

### Phase 1 and the end state

Phase 1 adds only this. Nothing reads the column yet, and the credential
manager and key broker do not change:

```mermaid
flowchart LR
    caller["Caller"] -- "x-api-key + x-tenant-id" --> ingress["space-api ingress"]
    ingress -- "header UUID, or nil UUID" --> sandboxes["sandboxes.tenant_id"]
```

In the end state every owned row carries the tenant, and the credential
manager names the tenant to the key broker by the row's `tenant_id` in place
of today's `COALESCE(upstream_org_id, organizations.id)`:

```mermaid
flowchart LR
    caller["Caller"] -- "x-api-key + x-tenant-id" --> ingress["space-api / data plane ingress"]
    ingress -- "header UUID, or nil UUID" --> rows["Owned rows<br/>sandboxes, templates, node_groups, ..."]
    ingress -- "tenant_id" --> limits["Rate limits and quotas<br/>(keyed by tenant)"]
    rows -- "the sandbox's tenant_id" --> credmgr["Credential manager"]
    credmgr -- "which tenant's key: tenant_id" --> broker["Key broker"]
    settings["tenant_settings<br/>BYOK on/off, snapshot URI, custom quotas"] --> ingress
```

- The API key says which caller it is. `x-tenant-id` says which tenant the
  request is for. The caller is fully trusted: it authenticates end users and
  assigns requests to tenants, and SPACE runs no tenant checks.
- A request with no `x-tenant-id` runs as the nil tenant,
  `00000000-0000-0000-0000-000000000000`.
- `tenant_id uuid` is the owner column on every owned row. There is no
  tenants table and no registry. API keys carry no tenant, and the actor on
  operations and audit records is the API key ID.
- Child rows (forks, restores, snapshots, archives, releases) take the tenant
  from their parent row. `tenant_id` never changes after insert, except once
  off the nil tenant.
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
| 1. Sandboxes | `tenant_id uuid` on `sandboxes`; `x-tenant-id` accepted at ingress with the nil fallback; sandbox creates write it | No | Yes: drop the column, stop reading the header |
| 2. Other tables | `tenant_id` on `templates`, `node_groups`, child and request tables; `tenant_settings` | No | Yes |
| 3. Switch | Settle NULL and nil rows, `NOT NULL`, readers and writers use `tenant_id`; broker takes workload identity plus tenant | Yes | Yes, until phase 4 |
| 4. Drop | Federated headers, `org_id` columns, then organization, user and federated tables | n/a | Only to an empty schema |

The BYOK key tables move last, after a dry-run unwrap of every data key through
`tenant_id` comes back clean.

## Low-level design

### Phase 1: sandboxes

A migration PR, then a code PR.

Migration:

- `ALTER TABLE sandboxes ADD COLUMN tenant_id uuid`. Nullable, no default:
  catalog only, no rewrite.
- No insert trigger and no comparison with `org_id`. Writers that do not set
  the column (binaries older than the code PR, `scripts/bootstrap-templates.sh`)
  leave it NULL, so rollback needs nothing.
- A `BEFORE UPDATE OF tenant_id` trigger refuses any change to a non-NULL
  value, except from the nil tenant to another value. NULL to a value stays
  allowed for phase 3.
- No index yet. Nothing reads the column until phase 3.
- The column comment says it is not read yet.

The down migration drops the trigger, its function and the column.

Code:

- An ingress step in `crates/l40_api/api/src/middleware/auth.rs`, after key
  authentication in `require_native_auth` and `require_e2b_api_key`, reads
  `x-tenant-id`, parses it as a hyphenated UUID and inserts the tenant into
  the request extensions and the request span. A missing header gives the nil
  tenant and increments a counter; a value that is not a UUID, or a repeated
  header, is a 400. Any authenticated key may send it.
- Console sessions and admin create-on-behalf get the nil tenant.
- `SandboxCreate` gains `tenant_id`, bound by `insert_unplaced_at` and
  `insert_pooled`. Cold creates and warm-pool adoptions write the request's
  tenant. Forks and restores copy the parent row's `tenant_id`, or nil for a
  parent that predates the column; a request tenant that differs from the
  parent's is counted.
- Native creates are queued, and `CreateSandboxOperationPayload` refuses
  unknown fields, so the payload's `tenant_id` is written only when
  `SPACE_NATIVE_CREATE_TENANT_ID_ENABLED` is on. The flag is turned on after
  every executor reads the field. Until then native rows get nil, and the
  counter records the header as dropped rather than received.
- Idempotency records are keyed by organization, so a create's request
  fingerprint folds in a non-nil tenant. Reusing one idempotency key for two
  tenants is a 409, not a replay of the other tenant's operation. Requests
  without a tenant keep their existing fingerprints.
- The federated headers and their resolution are unchanged.
- The request-rate limiter from SPACE#2987 can add a per-tenant bucket keyed
  by the header later. That needs no table.

### Phase 2: other tables

Same shape as phase 1 for `templates` and `node_groups`, then the child and
request tables. Writers bind `tenant_id` themselves; there are no insert
triggers.

| Table | Writers take `tenant_id` from |
| --- | --- |
| `snapshots` | `sandboxes` by `sandbox_id` |
| `sandbox_archives` | `sandboxes` by `sandbox_id` |
| `template_releases` | `templates` by `(template_name, org_id)` |
| snapshot and release storage locations | their snapshot or release |
| `public_operations`, `public_idempotency_records`, `data_plane_sessions` | the request's tenant (no single parent row) |

`api_keys` gets no `tenant_id`: one key serves every tenant its caller
serves.

`tenant_settings` is created here: `tenant_id uuid PRIMARY KEY`,
`byok_enabled`, `snapshot_base_object_storage_uri` and the custom quota
limits, all defaulting to today's defaults. It is filled from `organizations`
for the organizations that change a default, and read from phase 3.
`snapshots` and `sandbox_archives` gain the storage URI they were written
under, so moving the setting does not break older material.

`clusters.managing_org_id` is not a tenant and is left out until someone
decides what it becomes.

### Phase 3: switch

1. Count NULL and nil-tenant rows in every table with `tenant_id`. Rows created
   before phase 1, or by callers that did not yet send the header, are the
   tail: mostly suspended sandboxes with no delete stage, their snapshots and
   archives, and long-lived templates.
2. Settle the tail once, with the numbers in hand: either a single `UPDATE`
   with `COALESCE(upstream_org_id, id::text)::uuid` from the row's
   organization, or retire the rows. The update trigger allows NULL or nil to a
   value. First confirm every `upstream_org_id` parses as a UUID.
3. Make the column required where the table needs it: add
   `CHECK (tenant_id IS NOT NULL) NOT VALID`, `VALIDATE` it in a later
   migration, then `SET NOT NULL`, which uses the validated check and does not
   scan. Generic templates and shared node groups keep NULL, so those tables
   get `CHECK ((org_id IS NULL) = (tenant_id IS NULL))` instead.
4. Add the indexes readers need, `CONCURRENTLY`, one per migration.
5. Code: scoping, quotas, limits and the credential manager read `tenant_id`.
   Writers bind the tenant from the request or the parent row. Before the
   credential manager switches, a dry-run tool unwraps every existing data key
   through `tenant_id`; a clean run gates the switch.
   - The idempotency unique key becomes `(tenant_id, api_product, method,
     path_template, idempotency_key)`.
   - The federated grant store drops its `users` and `organizations` joins:
     the owner match goes under full trust, and the sibling borrow selects by
     `sandboxes.tenant_id`.
   - Queued operations store the API key ID in place of `actor_user_id`. The
     create and fork executors build an actor of tenant plus key from the
     operation row instead of loading a `User`, and the controllers that take
     `&User` take that actor.
   - Settings reads (`byok_enabled`, the snapshot base URI, limit overrides)
     move to `tenant_settings`.
   - Responses drop owner email, upstream IDs and actor email, with notice to
     callers.
6. The key broker accepts workload identity plus tenant in place of the
   per-user service grant. Until it does, the federated user and grant
   headers stay.

### Phase 4: dropping the organization model

Each table goes through the same four steps as the Dec 2 drops
(`20261202171000` through `20261202171008`):

1. **Stop using it.** A code change removes every read and write. Ship it.
2. **Wait for the rollback floor.** No deployed binary, and no rollback target,
   may still use the table.
3. **Drop the foreign keys in one migration.** `lock_timeout = '200ms'` and
   `statement_timeout = '5s'`. Take the referenced table first with
   `LOCK TABLE ... IN ACCESS EXCLUSIVE MODE`, then the referencing tables with
   `NOWAIT`, so the migration never waits while holding the referenced table and
   cannot deadlock. A timeout or a `NOWAIT` refusal raises 55P03, which the
   migrator retries. Each drop carries `-- squawk-ignore ban-drop-constraint`.
   The down migration re-adds the keys with `SHARE ROW EXCLUSIVE` in the same
   order.
4. **Drop the table in its own migration,** as a single `DROP TABLE` statement
   with `-- squawk-ignore ban-drop-table, require-lock-timeout,
   require-statement-timeout`. The down migration re-creates it empty, with the
   baseline columns, constraints, indexes and grants. For a credential table it
   also revokes `space_user` and `space_ro`, as `20261202171005` does.

Order, from least to most coupled:

1. `org_id` foreign keys and columns on tables whose readers moved in phase 3.
   These foreign keys point at `organizations`:

   | Table | On delete |
   | --- | --- |
   | `sandboxes`, `templates`, `node_groups`, `users` | no action |
   | `sandbox_archives`, `clusters` (`managing_org_id`) | restrict |
   | `api_keys`, `public_operations`, `public_idempotency_records`, `credential_references`, `data_plane_org_revocation_epochs`, `org_master_keys`, `org_storage_vend_identities`, `template_tenant_publication_grants`, `template_build_base_grants` | cascade |

2. `sessions`, then `users`. The `*_user_id` foreign keys point at `users`:
   `sandboxes`, `sandbox_archives` (restrict), `api_keys.created_by`,
   `public_operations`, `data_plane_sessions`, `templates.delete_requested_by`,
   and the admin tables `firewall_rules`, `runtime_upgrade_campaigns` and
   `runtime_environment_policy` / `runtime_environment_states`. The admin
   tables record console operators, not tenants; with console login gone they
   record the admin API key, which must ship before `users` can go. API key
   authentication stops joining `organizations` and choosing an actor user,
   and console login, the organization and user admin routes and the
   `organization_exists` guards on admin routes are deleted in the same step.
3. `sandbox_federated_service_grants` and the federated owner code. The
   credential manager uses these grants to reach the key broker today, so they
   go only after it authenticates by workload identity.
4. The BYOK key tables, `org_master_keys`, `org_branching_keys`,
   `sandbox_volume_encryption`, `credential_references` and
   `org_storage_vend_identities`, re-keyed on `tenant_id`. Their foreign keys
   are composite, for example `(master_key_id, org_id)` into `org_master_keys`,
   so each one is replaced with a `(…, tenant_id)` key before the old one is
   dropped. Keys are never deleted by cascade.
5. `organizations` last, once nothing references it.

### Risks

- **A tail that never ages out.** Phase 3 settles it explicitly; nothing
  depends on it shrinking by itself.
- **Duplicate tenant values.** `upstream_org_id` is unique only per issuer, so
  two organizations could map to one tenant. Before phase 3 adds any unique
  index or switches scoping, a read-only query checks
  `COALESCE(upstream_org_id, id::text)` for duplicates.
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

## Open questions

- Do template publication grants between tenants survive?
- What does `clusters.managing_org_id` become?
