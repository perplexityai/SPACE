# Tenant identity: design

**Status: draft.** The high- and low-level design for the
[tenant identity RFC](../rfcs/2026-12-07-tenant-identity.md). The RFC fixes the
end state. This document says how SPACE gets there, change by change, and how
the organization model is removed.

## High-level design

### End state

```mermaid
flowchart LR
    caller["Platform service"] -- "x-api-key + x-tenant-id" --> ingress["space-api / data plane ingress"]
    ingress -- "tenant_id as sent" --> rows["Owned rows<br/>sandboxes, templates, node_groups, ..."]
    ingress -- "tenant_id" --> limits["Rate limits and quotas<br/>(Valkey, keyed by tenant)"]
    rows -- "sandbox tenant_id" --> credmgr["Credential manager"]
    credmgr -- "tenant reference = tenant_id" --> broker["Key broker"]
    config["Reviewed config<br/>BYOK tenants, custom quotas"] --> ingress
```

- The API key says which service calls. `x-tenant-id` says which tenant the
  request is for. A platform key is trusted to name any tenant.
- `tenant_id text` is the owner column on every owned row. There is no tenants
  table and no registry.
- Child rows (forks, restores, snapshots, archives, releases) take the tenant
  from their parent row. `tenant_id` never changes after insert.
- Dedicated capacity is a `node_groups` row with that `tenant_id`. BYOK and
  custom quotas are entries in reviewed config keyed by tenant ID.
- `organizations`, `users`, `sessions` and the federated owner tables are gone.

### Principles for the migration

- **No backfill up front.** New rows get `tenant_id`. Existing rows keep working
  through `org_id` until they are deleted or until the drop phase decides what
  to do with what is left.
- **The value matches the key broker by construction.** Until the
  organization model is gone, a row's `tenant_id` is the value the credential
  manager already sends the key broker for its organization:
  `upstream_org_id` for a federated organization, its `id` for a local one. No
  wrapped key is rewrapped.
- **Schema and code ship separately.** The migration isolation guard requires a
  change with migrations to carry no runtime code, so each phase is a migration
  PR followed by a code PR.
- **Drops follow the Dec 2 precedent.** Code stops using a table, the release
  that stopped using it becomes the rollback floor, then foreign keys are
  dropped, then the table.

### Phases

| Phase | What ships | Reads move? | Reversible |
| --- | --- | --- | --- |
| 1. Column | `tenant_id` on `sandboxes`, `templates`, `node_groups`, filled on insert by a trigger | No | Yes: drop the column |
| 2. Header | `x-tenant-id` accepted at ingress as an alias of `x-space-federated-org-id`; rate limits key on it | No | Yes |
| 3. Children | `tenant_id` on child and request tables, copied from the parent row | No | Yes |
| 4. Switch | Measure NULL rows, settle them, `NOT NULL`, readers and writers use `tenant_id` | Yes | Yes, until phase 5 |
| 5. Drop | `org_id` columns, then organization, user and federated tables | n/a | Only to an empty schema |

The BYOK key tables move last, after a dry-run unwrap of every data key through
`tenant_id` comes back clean.

## Low-level design

### Phase 1: the column

One migration, no runtime code.

- `ALTER TABLE ... ADD COLUMN tenant_id text` on `sandboxes`, `templates` and
  `node_groups`. Nullable, no default: catalog only, no rewrite.
- A `CHECK (tenant_id IS NULL OR char_length(tenant_id) BETWEEN 1 AND 128)`,
  `NOT VALID`, so adding it scans nothing. 128 matches the existing
  `organizations_owner_identity_shape_check` bound on `upstream_org_id`.
- A `BEFORE INSERT` trigger on each table fills `tenant_id` from the row's
  `org_id` when the insert leaves it NULL:
  `SELECT COALESCE(upstream_org_id, id::text) FROM organizations WHERE id = NEW.org_id`.
  A NULL `org_id` (generic templates, shared node groups) leaves it NULL.
  A writer that sets `tenant_id` itself must match that value, or the insert
  is refused, so the two columns can't disagree while both exist.
  - Every writer is covered with no code change: the sandbox store's
    `insert_unplaced_at` and `insert_pooled`, the template store, the node
    group store and `scripts/bootstrap-templates.sh`. Binaries older than the
    migration are covered too, so rollback needs nothing.
  - Forks and restores insert with the parent's `org_id`, so they inherit the
    parent's tenant.
  - The lookup is one primary key read on `organizations`, inside the insert
    that already checks the `org_id` foreign key on the same row.
- A `BEFORE UPDATE OF tenant_id` trigger refuses any update that changes a
  non-NULL `tenant_id`. NULL to a value stays allowed for phase 4.
- No index yet. Nothing reads the column until phase 4, and that phase adds
  indexes `CONCURRENTLY` in their own migrations.
- The column comment says it is not read yet.

The down migration drops the triggers, functions and columns.

### Phase 2: the header

Code only.

- `federated_owner_from_headers` (`crates/l40_api/federated/identity/resolver/src/ingress.rs`)
  reads `x-tenant-id` and `x-space-federated-org-id`. Either one is accepted.
  If both are present with different values, the request is refused with the
  same error as an invalid org header. `owner_headers_present` counts
  `x-tenant-id` too, so an untrusted key that sends it is refused, as it is
  today for the federated headers.
- The data plane's copy of the header list (`crates/l40_api/data/plane/server/src/lib.rs`)
  gets the same rule.
- Resolution is unchanged: the tenant ID becomes the upstream org ID, and
  `materialize_owner` creates or finds the organization row, so phase 1's
  trigger stores exactly what the caller sent.
- The user header stays required while `sandboxes.user_id` is `NOT NULL`. It
  becomes optional in phase 4.
- The request-rate limiter from SPACE#2987 can add a per-tenant bucket keyed
  by the header. That needs no table.

### Phase 3: child and request tables

Same shape as phase 1: a migration with nullable columns, the `NOT VALID`
check, and an insert trigger, except the trigger copies from the parent row,
not from `organizations`.

| Table | Fills `tenant_id` from |
| --- | --- |
| `snapshots` | `sandboxes` by `sandbox_id` |
| `sandbox_archives` | `sandboxes` by `sandbox_id` |
| `template_releases` | `templates` by `(template_name, org_id)` |
| snapshot and release storage locations | their snapshot or release |
| `public_operations`, `public_idempotency_records`, `data_plane_sessions` | `organizations` by `org_id` (no single parent row) |
| `api_keys` | `organizations` by `org_id`; this is the tenant of a single-tenant key |

`clusters.managing_org_id` is not a tenant and is left out until someone
decides what it becomes.

### Phase 4: switch

1. Count NULL rows in every table with `tenant_id`. Rows created before phase 1
   that are still alive are the tail: mostly suspended sandboxes with no delete
   stage, their snapshots and archives, and long-lived templates.
2. Settle the tail once, with the numbers in hand: either a single `UPDATE`
   with the same `COALESCE` the trigger uses, or retire the rows. The trigger
   already allows NULL to a value.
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
6. Drop the insert triggers once every writer binds `tenant_id`.

### Phase 5: dropping the organization model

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

1. `org_id` foreign keys and columns on tables whose readers moved in phase 4.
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
   tables record console operators, not tenants, so they need a replacement
   actor (the API key, or the console's own operator ID) before `users` can go.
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

- **A tail that never ages out.** Phase 4 settles it explicitly; nothing
  depends on it shrinking by itself.
- **Duplicate tenant values.** `upstream_org_id` is unique only per issuer, so
  two organizations could map to one tenant. Before phase 4 adds any unique
  index or switches scoping, a read-only query checks
  `COALESCE(upstream_org_id, id::text)` for duplicates.
- **BYOK.** A wrong `tenant_id` on a sandbox with a customer-managed key makes
  its data unreadable. The phase 1 trigger computes the same value the
  credential manager sends today, and phase 4's dry-run unwrap gates the
  switch.

## Open questions

- Do template publication grants between tenants survive?
- What actor do the admin tables record once `users` is gone?
- What does `clusters.managing_org_id` become?
