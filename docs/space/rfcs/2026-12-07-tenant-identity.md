# Tenant identity

**Status: proposal.** Give SPACE one identity for the owner of work, the
tenant, named by the caller on every request with `x-tenant-id` and trusted as
sent. This replaces the organization, user and federated-owner model, and the
owner tuple in the
[federated owner ingress](../../../crates/l40_api/federated/identity/resolver/src/ingress.rs).
The [design](../design/tenant-identity.md) gives the phases and says how each
workload moves.

## Decisions requested

1. **Full trust:** the caller authenticates end users, assigns each request to
   a tenant and decides what that tenant may do. SPACE authenticates the API
   key, takes the tenant as sent and runs no tenant checks of its own.
2. **One header:** `x-tenant-id` names the tenant. The federated org, user and
   grant headers are removed, not aliased.
3. **A column, not a registry:** every owned row stores `tenant_id uuid`.
   SPACE keeps no tenants table and no mapping; a tenant that changes a
   default has an optional `tenant_settings` row.
4. **Nil fallback:** a request without `x-tenant-id` runs as the nil tenant,
   `00000000-0000-0000-0000-000000000000`.
5. **Delete, don't migrate:** `organizations` and `users` are dropped, with
   console and password login, the organization hierarchy, organization and
   user admin, `clusters.managing_org_id` and per-user scoping.

Proving a tenant claim, per-caller sub-limits inside a tenant, tenant
offboarding and encrypting SPACE's own Postgres fields under the customer key
need separate designs.

## Before: organizations, users and federated owners

An API key belongs to one organization, and authentication picks one of its
users as the request's actor. Computer names the end customer with
`x-space-federated-org-id` and `x-space-federated-user-id`; SPACE resolves
that pair to its own organization and user rows, and every owned row stores
their `org_id` and `user_id`. A request without the headers runs as the key's
organization. Quotas, private templates, dedicated node groups, idempotency
and BYOK all key on the organization, and the admin API authenticates console
sessions of users in the managing organization.

```mermaid
flowchart LR
    accTitle: Current owner identity
    accDescr: A caller sends its API key and optionally the federated org and user headers. Authentication maps the key to an organization and an actor user, and the federated resolver maps the headers to SPACE organization and user rows. Owned rows store org_id and user_id, and the credential manager names the broker tenant from the organization row.
    caller["Caller"] -- "x-api-key<br/>+ federated org and user" --> auth["Key auth<br/>org + actor user"]
    auth --> resolver["Federated resolver"]
    resolver --> accounts["organizations / users"]
    accounts --> rows["Owned rows<br/>org_id, user_id"]
    rows --> credmgr["Credential manager"]
    credmgr -- "COALESCE(upstream_org_id, id)<br/>+ per-user grant" --> broker["Key broker"]
```

## After: one trusted tenant header

The key says which caller it is and nothing else. `x-tenant-id` says which
tenant the request is for, every owned row carries it, and the credential
manager names the broker tenant from the row.

```mermaid
flowchart LR
    accTitle: Proposed tenant identity
    accDescr: A caller sends its API key and x-tenant-id. Key auth checks only the key. The tenant, or the nil tenant when the header is absent, is written to owned rows and keys rate limits and quotas. Optional tenant_settings rows supply non-default settings. The credential manager names the broker tenant by the row's tenant_id.
    caller["Caller"] -- "x-api-key + x-tenant-id" --> auth["Key auth"]
    auth -- "tenant, or nil" --> rows["Owned rows<br/>tenant_id"]
    auth -- "tenant" --> limits["Rate limits and quotas"]
    settings["tenant_settings<br/>(optional)"] --> limits
    rows --> credmgr["Credential manager"]
    credmgr -- "tenant_id" --> broker["Key broker"]
```

## Required contract

### Tenant ID and requests

The tenant ID is the UUID the caller already uses for the customer; for
Computer that is the Perplexity organization UUID it sends today as
`x-space-federated-org-id`. Accept only the 36-character hyphenated form, in
any case, and store and log it canonically (lowercase, hyphenated). Refuse
braced, `urn:uuid:` and unhyphenated spellings so every system keys a tenant
by the same string.

| `x-tenant-id` | Result |
| --- | --- |
| A UUID | The request runs as that tenant |
| Missing | The request runs as the nil tenant |
| Not a UUID, empty or repeated | 400 |

Read the header only after key authentication, so a bad credential is refused
for its credential whatever the header says. Parsing is input validation, not
authorization: a tenant SPACE has never seen is valid, and its first request
creates its first rows with default settings.

The namespace is global, not per key: two callers that send one ID act for one
tenant and share its quota and key. **Callers must agree on one ID per
customer;** if Computer and API platform send different IDs for the same
customer, SPACE sees two tenants. The value never changes for a tenant. For a
BYOK tenant it is the broker's tenant reference, so a different value is a
different tenant that cannot read the first one's data.

### Trust, keys and actor

An API key authenticates by its hash alone and carries its kind (service or
admin), never an organization, tenant or user. One key serves every tenant its
caller serves. The actor on operations, audit records and logs is the key ID;
queued operations store it and run as tenant plus key, without loading a user.
The admin API, which today accepts only console and password sessions gated
on `clusters.managing_org_id`, moves to the admin key kind before those are
deleted. Admin routes that act for a tenant take its UUID unchecked.

**The key stops being a tenant boundary.** A buggy, leaked or compromised key
can act as any tenant on the cluster: use its quota and capacity, and read,
exec into or delete its sandboxes. Keep keys few and server-side. BYOK tenants
keep their control at the broker, where revoking the key stops their
sandboxes. Request logs record the key on every call, so misuse traces to a
caller.

### Nil tenant

Every request without the header shares the nil tenant. That includes
Computer users with no organization, and changes nothing for them: Computer
sends them no owner headers today, so they already share the service key's
organization and quota, and Computer keeps them out of each other's
sandboxes. Rate limits and BYOK must not depend on the nil tenant. Count
fallbacks so callers that still omit the header can be found; once every known
caller sends it, a missing header may become a 400 outside an allowlist of
keys.

### Scoping and storage

Read, exec, data-plane and delete paths scope by the request's tenant against
the row's `tenant_id`; another tenant's row answers as not found. Tenants are
flat, with no hierarchy, and every key that names a tenant sees all of its
sandboxes. A per-user view inside a tenant is the caller's job. Idempotency is
scoped by tenant: one idempotency key sent for two tenants is two requests.

`tenant_id` is the owner column on sandboxes, snapshots, archives, templates,
template releases, template build and publication grants, node groups, warm
pools, public operations, idempotency records, data-plane sessions and the key
tables. API keys carry none. Rows that belong to no tenant, such as generic
templates and shared node groups, keep it NULL under a per-table check
constraint.

Write `tenant_id` at insert. A trigger refuses later changes except one move
off the nil tenant, so rows created before their caller sent the header can be
settled. Children (forks, restores, snapshots, archives, releases) copy the
parent's tenant, never the request's; count and log a request whose tenant
differs from the parent's. Snapshots and archives record the storage URI they
were written under, so a tenant's storage setting can change without breaking
older material.

### Tenant settings

Most tenants have none. `tenant_settings` holds one optional row per tenant:
BYOK on or off, the snapshot base object storage URI and custom quota limits.
A tenant with no row gets defaults, and a row never gates whether a tenant may
make requests. Dedicated capacity is a node group row with that tenant's
`tenant_id`.

### Customer-managed keys

The chain is unchanged: customer key, a per-tenant intermediate key from the
broker, one data encryption key (DEK) per sandbox for its whole life, then the
LUKS volume key. The broker backs BYOK volume encryption and, where it is the
default key provider, credential `Encrypt`/`Decrypt` for every tenant. Its
tenant reference is `tenant_id` in canonical form. Rotation rewraps DEK rows
and leaves LUKS headers and snapshots untouched; a fork gets its own DEK. A DEK
row lives as long as any archive or snapshot needs it, and key tables never
delete by cascade.

Grants today are minted per user and used per tenant
([`intermediate_key_identity.rs`](../../../crates/l40_api/credmgr/server/src/intermediate_key_identity.rs)).
SPACE stores a sealed grant on the sandbox it arrived with, accepts it only if
the sandbox's owner matches the grant's upstream issuer, organization and
subject, and lends the freshest live grant to org-scoped operations. Dropping
organizations and users does not wait on the broker: the owner match goes
under full trust and the borrow selects by `tenant_id`. In the end state SPACE
authenticates to the broker by workload identity plus tenant, so suspend,
restore and rotation need no user; that broker-side change retires the grant
headers. Revocation reaches running sandboxes through a watchdog within the
documented window.

### What callers see

List responses lose the owner's email and upstream organization and subject
IDs; operation responses lose `actor_email`; API key lists lose the creator's
email. The key ID takes the actor's place where one is shown. Record the
tenant on request spans and logs, never as a metric tag: tenant IDs are
unbounded.

## Workloads keyed by tenant

| Workload | Today | On `tenant_id` | Works? |
| --- | --- | --- | --- |
| Billing and usage | SPACE meters nothing. Callers bill on their own IDs; API platform bills on `api_org_id`, a random UUID. | Usage SPACE reports carries `tenant_id`; the caller maps it to a billing account. | Yes. Both known callers hold a UUID per billed customer. |
| Request-rate limits | One cluster-wide bucket per endpoint (#2987, closed, checked before auth). | A per-tenant bucket after key auth, limits from `tenant_settings`. | Yes. The nil tenant gets its own limit. |
| Sandbox quotas | Live sandboxes per `org_id` plus a per-user share ([`quota.rs`](../../../crates/l30_storage/public/operation/store/src/quota.rs)); per-org overrides in config. | Count by `tenant_id`, limits from `tenant_settings`. | Yes, with an index on live rows. The per-user share moves to the caller. |
| Dedicated node groups | A `node_groups` row with `org_id` is dedicated; `restricted` requires an org. | The same rules on `tenant_id`; placement matches the sandbox's tenant. | Yes. Any key naming the tenant gets its capacity, which is the caller's call. |
| BYOK and credential encryption | `byok_enabled` on the organization; key tables by `org_id`; broker name `COALESCE(upstream_org_id, organizations.id)` with a per-user grant; AAD binds `organizations.id`. | `tenant_settings`; key tables by `tenant_id`; broker name `tenant_id`; workload identity. | Partly. The name carries over only if the caller sends `upstream_org_id`. Workload identity and legacy AAD are still needed. |
| Templates | `generic` or `org_specific` with `org_id`; admin and reserved system templates owned by the managing organization. | Tenant-specific with `tenant_id`; admin and system templates generic. | Yes. Until it moves, a private template is visible to every tenant under one key's organization. |

## Migration and rollout

Existing rows keep the value the credential manager sends the broker today,
`upstream_org_id` for federated organizations and `organizations.id` for local
ones, so no intermediate key is reissued. Before any row is given a tenant,
check read-only that every non-NULL `upstream_org_id` parses as a UUID and that
no two organizations produce one value; the column is text, unique only per
issuer.

Wrapped keys also bind SPACE's own identifiers: volume DEKs seal
(`organizations.id`, sandbox ID) as associated data
([`kek.rs`](../../../crates/l20_domain/byok/model/src/kek.rs)) and `Encrypt`
envelopes seal (`organizations.id`, user UUID, purpose)
([`service.rs`](../../../crates/l40_api/credmgr/server/src/service.rs)). For a
federated organization `organizations.id` is not the tenant. Before
`organizations` and `users` are dropped, existing material either keeps its
legacy UUIDs on the key rows, used only to rebuild associated data, or is
rewrapped under `tenant_id`.

| Phase | Ships | Gate |
| --- | --- | --- |
| 1. Tag sandboxes | `sandboxes.tenant_id`; `x-tenant-id` at ingress with the nil fallback; creates write it, children copy it; a non-nil tenant joins the create idempotency fingerprint. Native creates carry it behind a flag. Nothing reads it. | The native flag turns on only once every executor reads the payload field. |
| 2. Tag the rest | `tenant_id` on the other owned tables; `tenant_settings`. Callers send the header everywhere. | The nil-tenant count shows who still omits it. |
| 3. Switch | Settle NULL and nil rows; `NOT NULL` and indexes; reads, scoping, idempotency, quotas, settings and limits move to the tenant; executors run as tenant plus key. | A dry-run unwrap of every DEK and envelope through `tenant_id` comes back clean. |
| 4. Remove | The federated headers, console login, organization and user admin; then the `org_id` and `*_user_id` columns, `organizations`, `users`, `sessions` and the federated tables. | Phase 3 is the rollback floor; the broker accepts workload identity before the grant headers go. |

Implement in reviewable steps, one migration PR then one code PR per phase,
following the migration isolation guard. Until a workload's phase lands it
stays keyed by the key's organization, so a caller keeps the federated headers
until everything it depends on has moved.

## Open questions

- Which ID do Computer and API platform send for a customer both serve: the
  Perplexity organization UUID, `api_org_id`, or a namespaced UUID derived
  from either?
- Do Computer users with no organization stay on the nil tenant, or get a
  per-user tenant (for example a v5 UUID over the user ID) so SPACE can count
  them apart?
- Do existing wrapped keys keep their legacy organization and user UUIDs for
  associated data, or are they rewrapped under `tenant_id` before the drop?
- Does the trigger keep its one move off the nil tenant, or is `tenant_id`
  fixed at insert?
