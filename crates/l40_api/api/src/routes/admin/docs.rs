use axum::{
    Json,
    http::{HeaderValue, header},
    response::IntoResponse,
};
use pplx_space_runtime_environment_policy_store::PolicyChangeReason;
use serde_json::{Map, Value, json};

mod cross_org;
mod firewall_rules;
mod runtime_upgrade_campaigns;

const ADMIN_LLMS_TXT: &str = "SPACE Admin API\n\n\
- Admin OpenAPI: /openapi.json on admin.api.space hosts, /admin/api/openapi.json on shared hosts\n\
- Admin API base path: /v1 on admin.api.space hosts, /admin/api/v1 on shared hosts\n\
- SPACE API base path: /v1 on api.space hosts, /api/v1 on shared hosts\n\
- ECW (E2B-compatible) API base path: / on e2b.api.space hosts, /e2b/api on shared hosts\n";

pub(crate) async fn openapi_json() -> Json<Value> {
    Json(admin_openapi_value())
}

pub(crate) async fn llms_txt() -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; charset=utf-8"),
        )],
        ADMIN_LLMS_TXT,
    )
}

fn admin_openapi_value() -> Value {
    let mut spec = json!({
        "openapi": "3.1.0",
        "info": {
            "title": "SPACE Admin API",
            "version": env!("CARGO_PKG_VERSION"),
            "description": "Break-glass and fleet-operation APIs for SPACE operators."
        },
        "servers": [
            { "url": "/v1" },
            {
                "url": "/admin/api/v1",
                "description": "Shared-host admin API root"
            }
        ],
        "security": [
            { "apiKey": [] }
        ],
        "paths": {
            "/nodes": {
                "get": {
                    "summary": "List node inventory and optional diagnostic counts",
                    "description": "Set include_occupancy=false for metadata-only inventory with null occupancy counts. Legacy requests compute counts; sort=drainability always computes diagnostics. When the database cancels the counting statement (SQLSTATE 57014, normally its statement_timeout), a listing that is not sorted by drainability still returns every node, with null occupancy counts and occupancy_unavailable true; a sort=drainability listing fails instead, since it cannot rank without the counts. occupancy_unavailable is absent whenever the counts were computed or not asked for. Every node carries instance_id: the EC2 instance its Kubernetes registration last reported from the Node's AWS providerID, or null when none is recorded (a Direct node, a provider other than AWS, or a registration from a release that does not report one). Every node also carries runtime_installations and, when recorded, node_group_id. k8s_node_present reports whether the API's Node cache contains the named Kubernetes Node. It is omitted on the Direct substrate, before the cache's first list, when the cache holds no Node at all, for a node without a Kubernetes name, and on action responses. Only a present Node reports cordoned (spec.unschedulable), from the same snapshot. reconcile_trigger is present when the node has a queued state-reconciliation trigger; per-facet work in node_reconcile_queue is not shown. A node a v2 drain runs on carries drain_engine v2 and drain: the drain's generation and deadline, whether it is being cancelled (an undrain the cluster controller hasn't finished on the node) or fenced for termination, every sandbox recorded as evacuated (evacuated_total), and the node's last report as the cluster controller stored it (evacuated, pending with each sandbox's wait, whether running and whether a warm-pool member, blocked, reported_at, evacuated_grew_at); both are absent for a v1 drain or none, and drain is absent when the stored state can't be read.",
                    "parameters": [
                        { "name": "include_occupancy", "in": "query", "schema": { "type": "boolean", "default": true } }
                    ],
                    "responses": {
                        "200": { "description": "Node page" }
                    }
                }
            },
            "/nodes/{node_id}": {
                "get": {
                    "summary": "Get one node and optional diagnostic counts",
                    "description": "Set include_occupancy=false to read metadata without sandbox or snapshot accounting; occupancy counts are then null. When the database cancels the counting statement (SQLSTATE 57014, normally its statement_timeout), the node is still returned, with null occupancy counts, no drainability and occupancy_unavailable true; occupancy_unavailable is absent otherwise. The node carries instance_id, as on the node list, and also runtime_installations and, when recorded, node_group_id. k8s_node_present reports whether the API's Node cache contains the named Kubernetes Node. It is omitted on the Direct substrate, before the cache's first list, when the cache holds no Node at all, for a node without a Kubernetes name, and on action responses. Only a present Node reports cordoned (spec.unschedulable), from the same snapshot. reconcile_trigger is present when the node has a queued state-reconciliation trigger; per-facet work in node_reconcile_queue is not shown. A node a v2 drain runs on carries drain_engine v2 and drain, as on the node list.",
                    "parameters": [
                        { "name": "include_occupancy", "in": "query", "schema": { "type": "boolean", "default": true } },
                        { "name": "node_id", "in": "path", "required": true, "schema": { "type": "string", "format": "uuid" } }
                    ],
                    "responses": {
                        "200": { "description": "Node" },
                        "404": { "description": "Node not found" }
                    }
                }
            },
            "/nodes/{node_id}:cordon": {
                "post": {
                    "summary": "Mark a node unschedulable for new sandbox placement",
                    "parameters": [
                        { "name": "node_id", "in": "path", "required": true, "schema": { "type": "string", "format": "uuid" } }
                    ],
                    "responses": {
                        "200": { "description": "Cordon accepted" },
                        "409": { "description": "Node transition conflict" },
                        "501": { "description": "Not available on the active substrate" },
                        "503": { "description": "Either the substrate cordon change failed; the action writes nothing in the database: the body carries error, db_state (the node as re-read after the attempt) and reconciler_will_retry (true when the node-drain reconciler re-asserts the cordon: a Kubernetes-managed node already draining or terminating; this assumes the cluster runs that reconciler, SPACE_NODE_DRAIN_ENABLED). Or the database turned the request away for lock contention (a lock timeout, for example): the body carries only error, and whether the action took effect isn't known, so read the node. Never 502 or 504." }
                    }
                }
            },
            "/nodes/{node_id}:uncordon": {
                "post": {
                    "summary": "Return a node to normal scheduling",
                    "parameters": [
                        { "name": "node_id", "in": "path", "required": true, "schema": { "type": "string", "format": "uuid" } }
                    ],
                    "responses": {
                        "200": { "description": "Uncordon accepted" },
                        "409": { "description": "Node transition conflict: the node is draining, drained or terminating, or its v2 drain's undrain is still being cancelled on the node, which may still be sealed (code drain_v2_cancel_pending); the cluster controller uncordons it once the cancel lands" },
                        "501": { "description": "Not available on the active substrate" },
                        "503": { "description": "Either the substrate uncordon change failed; the action writes nothing in the database: the body carries error, db_state (the node as re-read after the attempt) and reconciler_will_retry (always false: :uncordon runs only on a node with no drain phase, and nothing retries it). Or the database turned the request away for lock contention (a lock timeout, for example): the body carries only error, and whether the action took effect isn't known, so read the node. Never 502 or 504." }
                    }
                }
            },
            "/nodes/{node_id}:drain": {
                "post": {
                    "summary": "Begin break-glass node drain",
                    "parameters": [
                        { "name": "node_id", "in": "path", "required": true, "schema": { "type": "string", "format": "uuid" } }
                    ],
                    "requestBody": {
                        "required": false,
                        "description": "Optional drain options. An omitted body means a gentle drain that auto-replaces the instance on termination. Also accepted against a node already draining: gentle -> forced escalates the drain in place and preserves drain_started_at; the same mode leaves the mode alone but still clears drain_last_error; forced -> gentle is refused. A drain's replace_after_terminate is fixed when it starts: on an already-draining node, omit the field to escalate on the existing terms; one that disagrees with the drain in flight is a 409. With engine v2 the node runs the drain itself: once admitted it is sealed against VM activations, every resident but a running or stopped sandbox is made durable elsewhere, and each running sandbox keeps running, its calls open, reported pending with the wait hold, until the drain's deadline, hold_seconds after its start; from the deadline the node suspends them too. A v2 drain takes no mode. While it is draining, or its undrain hasn't finished, a call that could activate a sandbox of the node that isn't running (a start, wake, restore, resume or runtime recovery, or an access path that would wake it) is refused with a 503 and Retry-After; a running sandbox's calls go through. A suspended or restoring sandbox whose current snapshot is durable passes and lands on another node; a v2 drain doesn't move a stopped sandbox, so a stop, a kill or a rollback without restart of a sandbox on the node is refused with a 503 and Retry-After for as long as the drain lasts, its undrain's cancel included, and one that appears anyway is reported pending and keeps the drain from drained; a sandbox the drain suspended stays suspended until a call wakes it. The drain itself releases no placement and retires no execution record: a suspended sandbox pinned to the node stays pinned until :terminate. Once drained or terminating, every call against its sandboxes is refused, with a 503 and Retry-After. A repeat on a v2 drain in flight may carry a shorter hold_seconds to move the deadline earlier; hold_seconds 0 suspends the running sandboxes at once.",
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "additionalProperties": false,
                                    "properties": {
                                        "mode": {
                                            "type": "string",
                                            "enum": ["gentle", "forced"],
                                            "default": "gentle",
                                            "description": "gentle: cordon the node and wait for resident sandboxes to leave on their own (auto-suspend on inactivity, user suspend, delete); user calls against them keep working. forced: evacuate every resident started/paused sandbox immediately and reject user calls against them with 409 for the whole drain window. forced also enables the stale-transient sweep, which flips any resident wedged in a non-evacuable transient lifecycle past the cluster's abandon age to failed, unrecoverably. That age is measured from the sandbox's own last lifecycle change, not from the drain, so a resident already wedged longer than it is flipped on the first tick after the write — escalating a long-parked gentle drain has no grace period. Read both node_drain.sandboxes_remaining and node_drain.drain_blockers first: neither is a superset of what the sweep destroys (they differ in both the lifecycles and the node-pinning column they count), so two zeros is the only reassuring answer. A v2 drain takes no mode: mode forced on it is refused (400); drain with hold_seconds 0 to suspend its running sandboxes at once."
                                        },
                                        "engine": {
                                            "type": "string",
                                            "enum": ["v1", "v2"],
                                            "description": "The drain engine. Omitted, a new drain runs on v1 and a drain in flight keeps its engine; naming another engine than the one in flight is a 409. While SPACE_DRAIN_V2_ENABLED is on, v1 and v2 drains never run together: every v1 :drain, one that names engine v1 or names none and doesn't repeat a v2 drain in flight, is refused with a 409 (code drain_v1_refused_while_v2_enabled); :undrain and :terminate are not. v2 seals the node and lets it make its residents durable itself. It needs SPACE_DRAIN_V2_ENABLED (400 when off), a Kubernetes worker node with its EC2 instance recorded (409), a node whose heartbeat is fresh (409, code drain_v2_node_heartbeat_stale), a node that holds no stopped sandbox, which a v2 drain doesn't move (409, code drain_v2_stopped_sandboxes, with the count: delete them, or start them, then drain again; the start asks the node's own preview which sandboxes it holds, and starts the drain unchecked when the preview can't be read), and one of the cluster's evacuation slots, SPACE_DRAIN_V2_MAX_EVACUATING_NODES of them (409, code drain_v2_evacuation_cap, with Retry-After). A v2 drain holds its slot for the whole drain, its hold included, until it reaches drained or its undrain's cancel finishes on the node; to free one, shorten a drain in flight with hold_seconds 0 or undrain one. A node whose heartbeat is stale is refused with Retry-After 60, and a node whose previous v2 drain's undrain is still finishing with a 409."
                                        },
                                        "hold_seconds": {
                                            "type": "integer",
                                            "minimum": 0,
                                            "maximum": 31536000,
                                            "description": "How long a v2 drain keeps running sandboxes running, in seconds from its start, at most a year; 0 for none. Required to start a v2 drain; there is no default. Its deadline, drain_started_at plus hold_seconds, is stored as drain_status.deadline_at in Unix seconds. On a v2 drain in flight a shorter hold moves the deadline earlier, the same one changes nothing, and a longer one is a 409. Refused (400) on any other drain."
                                        },
                                        "replace_after_terminate": {
                                            "type": "boolean",
                                            "description": "false makes the eventual ASG terminate decrement desired capacity, for a blue/green rollout where the incumbent group must shrink monotonically. Omit the field rather than sending null. On the request that starts a drain, omitting it means true (the ASG auto-replaces the instance). On a node already draining the replacement intent is fixed and cannot be changed: omitting the field escalates on the existing terms, and sending one that disagrees with the drain in flight is a 409 — use :undrain and a fresh :drain to change the terms."
                                        },
                                        "require_undrained": {
                                            "type": "boolean",
                                            "default": false,
                                            "description": "true makes the request start-only: it is a 409 if the node already has any drain phase, checked under the same row lock as the write, so it can never escalate or repeat a drain somebody else started. For automation that starts drains; leave it false to escalate a drain in place."
                                        }
                                    }
                                }
                            }
                        }
                    },
                    "responses": {
                        "200": { "description": "Drain accepted, escalated in place, or already in the requested mode" },
                        "409": { "description": "Node transition conflict: the node's drain_phase does not accept :drain, the request asked to downgrade an in-flight forced drain to gentle, it carried a replace_after_terminate disagreeing with the drain already in flight, or it set require_undrained and the node already has a drain phase. A v1 drain (one that doesn't run v2) while SPACE_DRAIN_V2_ENABLED is on (code drain_v1_refused_while_v2_enabled). For engine v2: an engine other than the drain in flight's, a previous v2 drain whose undrain is still finishing on the node (under any engine), a node not managed by Kubernetes, not a worker (a builder's node-api serves no DrainNode) or without its EC2 instance recorded, a start whose node's previous v2 drain finished cancelling while it waited (with Retry-After; retry), a hold_seconds longer than the v2 drain in flight's, a node whose heartbeat is stale (code drain_v2_node_heartbeat_stale, with Retry-After 60), a node that holds stopped sandboxes by its own preview (code drain_v2_stopped_sandboxes, with stopped and stopped_sandbox_ids), or every evacuation slot held (code drain_v2_evacuation_cap, with Retry-After, evacuating and max_evacuating)" },
                        "400": { "description": "An invalid drain request: engine v2 while SPACE_DRAIN_V2_ENABLED is off, a v2 drain started without hold_seconds, a hold_seconds over 31536000 or on any drain but a v2 one, or mode forced on a v2 drain" },
                        "501": { "description": "Not available on the active substrate" },
                        "503": { "description": "Either the substrate cordon change failed after the action's database write committed: the body carries error, db_state (the node as re-read after the commit) and reconciler_will_retry (true when the node-drain reconciler re-asserts the cordon: a Kubernetes-managed node left draining or terminating; this assumes the cluster runs that reconciler, SPACE_NODE_DRAIN_ENABLED). Or the database turned the request away for lock contention (a lock timeout, for example): the body carries only error, and whether the action took effect isn't known, so read the node. Never 502 or 504." }
                    }
                }
            },
            "/nodes/{node_id}:undrain": {
                "post": {
                    "summary": "Cancel a draining or drained node state",
                    "description": "Under a v2 drain the phase clears at once and the drain's engine stays until the cluster controller has cancelled the drain on the node, which unseals it and hands nothing back: a sandbox the drain suspended stays suspended until a call wakes it. An undrain finds every placement and execution record as the drain left them: a :terminate writes none before its fence, refused or not. The node stays cordoned until then. A v2 node in terminating may be undrained until its instance is fenced for termination, a 409 after.",
                    "parameters": [
                        { "name": "node_id", "in": "path", "required": true, "schema": { "type": "string", "format": "uuid" } }
                    ],
                    "responses": {
                        "200": { "description": "Undrain accepted" },
                        "409": { "description": "Node transition conflict" },
                        "503": { "description": "Either the substrate cordon change failed after the action's database write committed: the body carries error, db_state (the node as re-read after the commit) and reconciler_will_retry (true when the node-drain reconciler re-asserts the cordon: a Kubernetes-managed node left draining or terminating; this assumes the cluster runs that reconciler, SPACE_NODE_DRAIN_ENABLED). Or the database turned the request away for lock contention (a lock timeout, for example): the body carries only error, and whether the action took effect isn't known, so read the node. Never 502 or 504." }
                    }
                }
            },
            "/nodes/{node_id}:terminate": {
                "post": {
                    "summary": "Terminate a fully drained node",
                    "description": "A v2 node moves from drained to terminating without asking the node; any other phase is a 409. Under the aws terminator, the cluster controller requires a fresh DrainNode report for this generation and terminate attempt and fences the recorded instance only if the machine identity still matches, the report lists nothing pending or blocked, and every sandbox it lists finished no longer needs the node (a suspended one only once a user wake would restore exactly its reported artifact from the catalog, or once that artifact is durable too while both of a wake's selections load the same other full capture at a usable storage location and the row lives on another node with nothing active). Sandbox rows and execution records that still name the node don't hold the fence, and the terminate writes none of them. Once EC2 lists the fenced instance terminated, the node is deleted, or let go when something still names it, which retires the active execution records of its suspended sandboxes on its Kubernetes name. An unfinished report, a different Node under the same name, a failed call or a missing instance normally returns the node to drained with why in drain_last_error. If another DrainNode call is in progress, the controller retries on the next tick. During the first 60 seconds from acceptance of a numbered request, normal ticks recheck pending work only when every entry names a non-running sandbox waiting on external with code LifecycleSettling or RecheckRequired and nothing is blocked or unrecorded. A later clean check can lead to termination without a second request. This window does not limit the first check or interrupt an in-flight call. If the last report for this attempt is still pending when the window expires, the node returns to drained without another call. Check drain.pending[].sandbox_id and drain.pending[].reason (when present) on GET /nodes/{node_id}. Upgrade all APIs serving :terminate before controllers so each request gets its own number. Older controllers may refuse immediately and may lack attempt guards. Quiesce requests before rollback and downgrade controllers first. An old API can carry over an expired attempt after a failed call; if refused, retry through an upgraded API.",
                    "parameters": [
                        { "name": "node_id", "in": "path", "required": true, "schema": { "type": "string", "format": "uuid" } }
                    ],
                    "responses": {
                        "200": { "description": "Terminate accepted" },
                        "409": { "description": "Node transition conflict" },
                        "501": { "description": "Not available on the active substrate" }
                    }
                }
            },
            "/nodes/{node_id}:force-upload-local-snapshots": {
                "post": {
                    "summary": "Trigger local snapshot upload repair for one node",
                    "description": "Asks the node to upload the snapshots of the suspended sandboxes pinned to it that the catalog holds no durable copy of. Accepted only under a v1 drain whose gate refuses wakes: drained, terminating, or draining in forced mode. Under a v2 drain, the node's drain uploads, while the node is sealed, each local snapshot of a suspended resident that the node has not recorded as backed up, so the action is refused in every phase of a v2 drain, its undrain's cancel included.",
                    "parameters": [
                        { "name": "node_id", "in": "path", "required": true, "schema": { "type": "string", "format": "uuid" } }
                    ],
                    "responses": {
                        "200": { "description": "Repair trigger result" },
                        "409": { "description": "The node has no drain, or a gentle v1 drain, whose gate is open to wakes; or a v2 drain, in any phase or with its cancel pending (code drain_v2_uploads_local_snapshots)" },
                        "501": { "description": "Not available on the active substrate" }
                    }
                }
            },
            "/operations": {
                "get": {
                    "summary": "List public operations across tenants for operator diagnostics",
                    "description": "actor_user_id is the user an operation runs as; for an admin sandbox create that is the sandbox owner. requested_by_user_id names the administrator who submitted a create_sandbox operation on the owner's behalf; it is null on every other operation, and on an admin create an older API release queued, or one queued while SPACE_ADMIN_CREATE_REQUESTED_BY_ENABLED was off. actor_email is the email actor_user_id's user has when the operation is read, so it follows a change of email; it is null when the operation has no actor, which includes once that user is deleted, since the delete also clears actor_user_id. It is not the actor_email of an admin audit event, which is a never-null copy of the actor's email taken when the request ran.",
                    "parameters": [
                        { "name": "org_id", "in": "query", "required": false, "schema": { "type": "string", "format": "uuid" } },
                        { "name": "state", "in": "query", "required": false, "schema": { "type": "string" } },
                        { "name": "kind", "in": "query", "required": false, "schema": { "type": "string" } },
                        { "name": "target_type", "in": "query", "required": false, "schema": { "type": "string" } },
                        { "name": "target_id", "in": "query", "required": false, "schema": { "type": "string" }, "description": "Matches target_id exactly as given. When the value is also a sandbox id, as sbx_<uuid> or a bare UUID, it matches the other form too, so fork operations are found whichever form they recorded their source in." },
                        { "name": "limit", "in": "query", "required": false, "schema": { "type": "integer", "minimum": 1, "maximum": 250 } }
                    ],
                    "responses": {
                        "200": { "description": "Operation list" },
                        "400": { "description": "Invalid filter" }
                    }
                }
            },
            "/operations/{operation_id}": {
                "get": {
                    "summary": "Get one public operation by id",
                    "description": "Returns the same operation shape as the list, including actor_email.",
                    "parameters": [
                        { "name": "operation_id", "in": "path", "required": true, "schema": { "type": "string" } }
                    ],
                    "responses": {
                        "200": { "description": "Operation" },
                        "404": { "description": "Operation not found" }
                    }
                }
            },
            "/warm-pools": {
                "get": {
                    "summary": "List cluster warm-pool configs",
                    "responses": {
                        "200": { "description": "Warm-pool config list" }
                    }
                },
                "put": {
                    "summary": "Create or update a cluster warm-pool config",
                    "responses": {
                        "200": { "description": "Warm-pool config" },
                        "400": { "description": "Invalid config" },
                        "404": { "description": "Template release not found" }
                    }
                }
            },
            "/warm-pools/{pool_id}": {
                "delete": {
                    "summary": "Disable a cluster warm-pool config",
                    "description": "Disables the named config (enabled = false, target_ready_slots = 0, preserving managed_by). When the config belongs to a release in its build's original environment, also disables same-shape configs across its twins; use POST /warm-pools/{pool_id}:retire to retire one config without cascading to twins.",
                    "parameters": [
                        { "name": "pool_id", "in": "path", "required": true, "schema": { "type": "string", "format": "uuid" } }
                    ],
                    "responses": {
                        "200": { "description": "Disabled warm-pool config" },
                        "404": { "description": "Warm-pool config not found" }
                    }
                }
            },
            "/warm-pools/{pool_id}:retire": {
                "post": {
                    "summary": "Retire one cluster warm-pool config without cascading to twins",
                    "description": "Disables only the named config (enabled = false, target_ready_slots = 0, preserving managed_by), leaving active twin configs for the same shape untouched while the retired release drains.",
                    "parameters": [
                        { "name": "pool_id", "in": "path", "required": true, "schema": { "type": "string", "format": "uuid" } }
                    ],
                    "responses": {
                        "200": { "description": "Retired warm-pool config" },
                        "400": { "description": "Malformed action path or invalid warm-pool UUID" },
                        "404": { "description": "Warm-pool config or action not found" }
                    }
                }
            },
            "/cluster": {
                "get": {
                    "summary": "Get cluster ownership metadata",
                    "responses": {
                        "200": { "description": "Cluster" }
                    }
                },
                "patch": {
                    "summary": "Update cluster ownership metadata",
                    "responses": {
                        "200": { "description": "Cluster" },
                        "403": { "description": "Caller is not a managing organization admin" }
                    }
                }
            },
            "/orgs": {
                "get": {
                    "summary": "List organizations visible to the caller",
                    "responses": {
                        "200": { "description": "Organization list" }
                    }
                },
                "post": {
                    "summary": "Create an organization",
                    "description": "theme_primary and theme_secondary must be #rgb or #rrggbb hex colors, and logo_url an absolute https URL without credentials (http only on localhost, 127.0.0.1 or [::1]).",
                    "responses": {
                        "201": { "description": "Organization" },
                        "400": { "description": "Invalid branding value; field names the request field" },
                        "403": { "description": "Caller is not a managing organization admin" }
                    }
                }
            },
            "/orgs/{org_id}": {
                "get": {
                    "summary": "Get an organization",
                    "responses": {
                        "200": { "description": "Organization" },
                        "404": { "description": "Organization not found" }
                    }
                },
                "patch": {
                    "summary": "Update an organization",
                    "description": "theme_primary and theme_secondary must be #rgb or #rrggbb hex colors, and logo_url an absolute https URL without credentials (http only on localhost, 127.0.0.1 or [::1]). Only a value that differs from the stored one is checked; null clears a field.",
                    "responses": {
                        "200": { "description": "Organization" },
                        "400": { "description": "Invalid branding value; field names the request field" },
                        "403": { "description": "Caller cannot manage the organization" }
                    }
                },
                "delete": {
                    "summary": "Delete an organization",
                    "responses": {
                        "204": { "description": "Deleted" },
                        "403": { "description": "Caller is not a managing organization admin, or the organization is the managing organization" },
                        "409": { "description": "Not deleted: rows still reference the organization. reason is org_has_users while it has users (delete them or move them to another organization); org_has_sandboxes while it has sandboxes, including deleted ones whose records are kept for retention; org_has_archived_sandboxes while it has archived sandboxes; org_has_templates while it owns a template that is not deleted; org_has_retained_deleted_templates when every template it owns is deleted but retention still keeps the records, with retained_until naming about when the last goes, omitted while a node still caches one (retry later); org_has_orphaned_snapshot_storage when it has no sandboxes but its master key still encrypts snapshot storage locations its deleted snapshots left behind, which the snapshot storage sweeper does not remove; org_has_volumes while it has volumes; org_has_node_groups while it owns node groups (release each with :assign-org and a null org_id, or delete it once its nodes are relabeled or retired); or org_manages_cluster when it became the managing organization during the request. When several remain, the next delete names the next. API keys, credentials and operations are deleted with the organization, and its child organizations are detached (their parent_id becomes null)" }
                    }
                }
            },
            "/orgs/{org_id}/users": {
                "get": {
                    "summary": "List users in an organization",
                    "responses": {
                        "200": { "description": "User list" }
                    }
                },
                "post": {
                    "summary": "Create a user in an organization",
                    "responses": {
                        "201": { "description": "User" },
                        "403": { "description": "Caller cannot manage the organization" },
                        "409": { "description": "Another user has the email; reason is email_in_use" }
                    }
                }
            },
            "/users/{user_id}": {
                "get": {
                    "summary": "Get a user",
                    "responses": {
                        "200": { "description": "User" },
                        "404": { "description": "User not found" }
                    }
                },
                "delete": {
                    "summary": "Delete a user",
                    "responses": {
                        "204": { "description": "Deleted" },
                        "409": { "description": "Not deleted. reason is self_mutation when the caller targeted itself, user_owns_sandboxes when the user still owns sandboxes, user_owns_retained_deleted_sandboxes when its only sandboxes are deleted ones whose records are kept for retention until retained_until (retry after that), user_owns_archived_sandboxes when it still owns archived sandboxes, or user_owns_volumes when volumes are still recorded under it" }
                    }
                }
            },
            "/users/{user_id}/role": {
                "put": {
                    "summary": "Update a user's role",
                    "responses": {
                        "200": { "description": "User" },
                        "409": { "description": "Caller attempted to change its own role" }
                    }
                }
            }
        },
        "components": {
            "securitySchemes": {
                "apiKey": {
                    "type": "http",
                    "scheme": "bearer"
                }
            }
        }
    });
    let paths = spec
        .get_mut("paths")
        .and_then(Value::as_object_mut)
        .expect("paths should be an object");
    insert_node_maintenance_paths(paths);
    insert_template_admin_paths(paths);
    insert_warm_pool_policy_paths(paths);
    insert_org_master_key_paths(paths);
    insert_api_key_paths(paths);
    insert_admin_sandbox_create_paths(paths);
    insert_admin_sandbox_action_paths(paths);
    insert_identity_profile_paths(paths);
    insert_audit_event_paths(paths);
    insert_rate_limit_paths(paths);
    firewall_rules::insert_firewall_rules_paths(paths);
    insert_debug_paths(paths);
    insert_runtime_environment_paths(paths);
    runtime_upgrade_campaigns::insert_runtime_upgrade_campaign_paths(paths);
    cross_org::insert_admin_sandbox_session_paths(paths);
    spec
}

fn insert_admin_sandbox_action_paths(paths: &mut Map<String, Value>) {
    paths.insert(
        "/sandboxes/{sandbox_id}:force-{action}".to_string(),
        json!({
            "post": {
                "summary": "Enqueue an audited break-glass sandbox lifecycle operation",
                "description": "Runs under the sandbox's owning organization. rollback takes the public :rollback body ({snapshot_name, auto_restart?}), part of the idempotency fingerprint, and refuses with 404 unless the rollback hidden operation is enabled for that organization; other actions ignore the body.",
                "parameters": [
                    { "name": "sandbox_id", "in": "path", "required": true, "description": "sbx_<uuid>, a dashed or undashed UUID in either case, or the sandbox pod name (space-sbx-<undashed uuid>, optionally with its -g<generation> suffix); surrounding whitespace is ignored", "schema": { "type": "string" } },
                    { "name": "action", "in": "path", "required": true, "schema": { "type": "string", "enum": ["start", "stop", "pause", "resume", "suspend", "restore", "wake", "kill", "rollback", "delete"] } },
                    { "name": "Idempotency-Key", "in": "header", "required": true, "schema": { "type": "string" } }
                ],
                "responses": {
                    "202": { "description": "Operation enqueued" },
                    "400": { "description": "Invalid sandbox id, action, rollback body or idempotency key" },
                    "404": { "description": "Sandbox not found, or rollback not enabled for its organization" },
                    "409": { "description": "Idempotency conflict" }
                }
            }
        }),
    );
    paths.insert(
        "/sandboxes/{sandbox_id}:drop-memory".to_string(),
        json!({
            "post": {
                "summary": "Enqueue an audited drop of a suspended sandbox's memory",
                "description": "Copies the sandbox's suspend snapshot, without its memory, to a disk-only artifact and repins the sandbox to it; the sandbox stays suspended and its next start boots from the disk. Only a Kubernetes sandbox that is suspended, unplaced and unencrypted, pinned to a durable full suspend snapshot that is its newest, whose node is gone and that no fork is reading, is eligible. The full snapshot is retained, so an operator can repoint the sandbox back to it. Until disk-only restore lands, a restore, start or wake of the dropped sandbox answers a retryable 503. Runs under the sandbox's owning organization; the reason is recorded in the operation and the audit event, and is part of the idempotency fingerprint. A sandbox already dropped isn't refused: the operation finds it done.",
                "parameters": [
                    { "name": "sandbox_id", "in": "path", "required": true, "description": "sbx_<uuid>, a dashed or undashed UUID in either case, or the sandbox pod name (space-sbx-<undashed uuid>, optionally with its -g<generation> suffix); surrounding whitespace is ignored", "schema": { "type": "string" } },
                    { "name": "Idempotency-Key", "in": "header", "required": true, "schema": { "type": "string" } }
                ],
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": {
                                "type": "object",
                                "required": ["reason"],
                                "additionalProperties": false,
                                "properties": { "reason": { "type": "string", "minLength": 1, "description": "Why the memory is dropped; must not be blank" } }
                            }
                        }
                    }
                },
                "responses": {
                    "202": { "description": "Operation enqueued" },
                    "400": { "description": "Invalid sandbox id, a missing or blank reason, or a missing or invalid idempotency key" },
                    "404": { "description": "Sandbox not found" },
                    "409": { "description": "The sandbox isn't eligible, with the reason, or an idempotency conflict" },
                    "503": { "description": "The memory drop is disabled (SPACE_MEMORY_DROP_ENABLED), or retry: another drop holds the sandbox (memory_drop_in_progress) or a fork of it is running (fork_active)" }
                }
            }
        }),
    );
}

fn insert_api_key_paths(paths: &mut Map<String, Value>) {
    paths.insert(
        "/orgs/{org_id}/api-keys".to_string(),
        json!({
            "get": {
                "summary": "List organization API keys without secret material",
                "description": "Any organization's keys, newest first. Revoked keys are listed, with revoked_at, only with include_revoked=true. last_used_at is when the key last authenticated through the API, recorded at most once every five minutes; data-plane uses are not recorded.",
                "parameters": [
                    { "name": "include_revoked", "in": "query", "required": false, "schema": { "type": "boolean", "default": false } }
                ],
                "responses": {
                    "200": { "description": "API key metadata list" },
                    "404": { "description": "Organization not found" }
                }
            },
            "post": {
                "summary": "Create an organization API key",
                "description": "Creates a key for any organization and returns the raw secret exactly once. The key calls only the allowed_surfaces APIs and acts as user_id, a user of the organization; user_id may be omitted only for the admin's own organization, whose key then acts as the calling admin. That user is stored as created_by. The audit event names the calling admin, the organization, the key and its user, never the secret.",
                "responses": {
                    "201": { "description": "API key metadata and one-time secret" },
                    "400": { "description": "Invalid name or API surfaces, user_id missing for another organization's key, or user_id is not a user of the organization" },
                    "403": { "description": "Caller is not a managing organization admin" },
                    "404": { "description": "Organization not found" },
                    "409": { "description": "The chosen user was deleted while the key was created" }
                }
            }
        }),
    );
    paths.insert(
        "/orgs/{org_id}/api-keys/{api_key_id}".to_string(),
        json!({
            "delete": {
                "summary": "Revoke an organization API key",
                "description": "The key stops authenticating at once and is listed with revoked_at when include_revoked=true. Revoking a revoked key succeeds and keeps its first revocation time.",
                "responses": {
                    "204": { "description": "Revoked" },
                    "404": { "description": "API key not found" }
                }
            }
        }),
    );
}

fn insert_node_maintenance_paths(paths: &mut Map<String, Value>) {
    paths.insert("/nodes/{node_id}/sandboxes".to_string(), json!({
                "get": {
                    "summary": "List active and target sandbox placements for one node",
                    "description": "At most 100 placement rows, in every lifecycle, deduplicated across active and target associations. No durability accounting or live census; GET /nodes/{node_id}/holds lists what holds the node. Ordered by sandbox UUID unless order=lifecycle_changed_desc. In id order, use next_after as the after cursor; with order=lifecycle_changed_desc, rows are newest lifecycle_changed_at first, then id descending, each carries lifecycle_changed_at, and the response has next_cursor instead of next_after, passed back as cursor. after and cursor each answer 400 with the other order. null means the last page. Keep the filters unchanged between pages. Concurrent placement changes may affect pagination.",
                    "parameters": [
                        { "name": "node_id", "in": "path", "required": true, "schema": { "type": "string", "format": "uuid" } },
                        { "name": "after", "in": "query", "schema": { "type": "string", "format": "uuid" } },
                        { "name": "lifecycle", "in": "query", "description": "Stored lifecycle to keep: a sandbox lifecycle or deleted. Repeat it, or separate values with commas, to keep any of several. An unknown value answers 400", "schema": { "type": "string" } },
                        { "name": "changed_since", "in": "query", "description": "RFC 3339 timestamp; keeps rows whose lifecycle_changed_at is at or after it, for example failed rows since a drain started", "schema": { "type": "string", "format": "date-time" } },
                        { "name": "order", "in": "query", "schema": { "type": "string", "enum": ["id", "lifecycle_changed_desc"], "default": "id" } },
                        { "name": "cursor", "in": "query", "description": "next_cursor from the previous order=lifecycle_changed_desc page", "schema": { "type": "string" } }
                    ],
                    "responses": {
                        "200": { "description": "Object containing sandboxes (id, lifecycle, active_node_id, target_node_id, and lifecycle_changed_at with order=lifecycle_changed_desc) and a nullable next_after, or with order=lifecycle_changed_desc next_cursor" },
                        "400": { "description": "Invalid UUID, cursor, lifecycle, timestamp or order, or a cursor for the other order" },
                        "403": { "description": "Managing organization administrator required" },
                        "404": { "description": "Node not found" }
                    }
                }
            }));
    paths.insert("/nodes/{node_id}/holds".to_string(), json!({
                "get": {
                    "summary": "List the sandboxes that hold one node, and why",
                    "description": "The rows the v1 node-release gates count against the node, also shown for v2 nodes for diagnosis: those whose active_node_id names it in a lifecycle the v1 :terminate guard counts, and the drain gate's blockers (target-pinned suspending, non-evacuation restoring and non-durable suspended rows, and rows with a full snapshot upload in flight from the node and no durable snapshot). A row the node census discounts is listed too. Each row has a reason, one of census_absent (active_node_id names the node, its fresh census omits the sandbox, and it is not a drain-gate blocker; under node_census_aware evidence no term counts it), evacuating (evacuation_restore_target is set; a forced drain still fails a marked suspending row older than stuck_transient_after_secs unless its suspend snapshot is recoverable), upload_in_flight, stuck_transient and transient (a resident transient lifecycle older or younger than stuck_transient_after_secs, the drain's stale-abandon age), local_only_snapshot (suspended with no durable snapshot), resident (started or paused) and termination_blocking (created, stopped, deleting, quarantined or an unmodelled value). terms has the gate terms that count it, under the residency_evidence the response reports: resident is the drain's resident scan (drainability live_residents), drain_blocker the drain gate's blocker set (drainability drain_blockers and the v1 :terminate 409's sandboxes_drain_blockers), and active_resident the occupancy scope (drainability terminate_blockers and the v1 :terminate 409's sandboxes_active). counted_by has three flags computed from those terms: terminate (active_resident or drain_blocker, what v1 :terminate refuses on), drain (resident or drain_blocker), and drain_with_termination_blocking_gate (what the drain counts when the cluster-controller's termination-blocking gate is on: resident, drain_blocker or active_resident, the same rows as terminate). The API does not read that gate's setting, and the drain's own in-flight evacuations are not visible here. Rows any term counts come first and rows no term counts last, each group ordered by reason in that order, then oldest lifecycle_changed_at first; at most 500 are listed, with truncated set when more exist, and total, reason_counts and term_counts cover every row. These terms describe the v1 drain gate and v1 :terminate occupancy guard; the v1 drained-node terminator refuses on the same rows. For v2, :terminate does not check these counts. The controller requires a fresh, finished worker report for the current drain generation and terminate attempt before fencing the instance. An empty list is not clearance to terminate. The sweeps that delete a node's row outside a drain also count rows this list omits, such as suspended rows with a durable snapshot, and a drained node can wait on its drain-keep annotation rather than on any sandbox.",
                    "parameters": [
                        { "name": "node_id", "in": "path", "required": true, "schema": { "type": "string", "format": "uuid" } }
                    ],
                    "responses": {
                        "200": { "description": "Object with node_id, residency_evidence, stuck_transient_after_secs, total, truncated, reason_counts, term_counts (resident, drain_blocker, active_resident) and holds, each with sandbox_id, lifecycle, lifecycle_changed_at, placement (active, target, both, or upload_source when only an upload from the node holds it), reason, counted_by (terminate, drain, drain_with_termination_blocking_gate), terms (resident, drain_blocker, active_resident) and facts (census_absent, durable_snapshot, upload_in_flight, upload_started_at, evacuation_restore_target, restore_attempt_count and next_restore_attempt_at when a cohort restore has failed, past_stuck_threshold)" },
                        "400": { "description": "Invalid UUID" },
                        "403": { "description": "Managing organization administrator required" },
                        "404": { "description": "Node not found" }
                    }
                }
            }));

    if let Some(nodes) = paths.get_mut("/nodes").and_then(Value::as_object_mut) {
        nodes.insert(
            "post".to_string(),
            json!({
                "summary": "Register a direct/self-managed node",
                "responses": {
                    "201": { "description": "Node registered" },
                    "400": { "description": "Invalid node registration" },
                    "500": { "description": "Internal error, such as a database failure or the API's own internal TLS setup for the verify probe" },
                    "501": { "description": "Not available on the active substrate" },
                    "503": { "description": "With verify, the node-api could not be reached, NodeInfo failed, or the node answered an unknown role or invalid node id; or a database lock timeout. Never 502 or 504." }
                }
            }),
        );
    }
    if let Some(node) = paths
        .get_mut("/nodes/{node_id}")
        .and_then(Value::as_object_mut)
    {
        node.insert(
            "patch".to_string(),
            json!({
                "summary": "Update a direct/self-managed node registration",
                "responses": {
                    "200": { "description": "Node" },
                    "404": { "description": "Node not found" },
                    "500": { "description": "Internal error, such as a database failure, a node with no node_api_endpoint to verify, or the API's own internal TLS setup for the verify probe" },
                    "501": { "description": "Not available on the active substrate" },
                    "503": { "description": "With verify, the node-api could not be reached, NodeInfo failed, or the node answered an unknown role or invalid node id; or a database lock timeout. Never 502 or 504." }
                }
            }),
        );
        node.insert(
            "delete".to_string(),
            json!({
                "summary": "Tombstone a direct/self-managed node registration",
                "responses": {
                    "204": { "description": "Deleted" },
                    "404": { "description": "Node not found" },
                    "501": { "description": "Not available on the active substrate" }
                }
            }),
        );
    }
    for (path, summary, response) in [
        (
            "/nodes:refresh-status",
            "Enqueue node status, sandbox inventory, and template inventory refresh",
            "Refresh enqueue summary",
        ),
        (
            "/nodes:reconcile",
            "Enqueue selected node reconciliation facets",
            "Reconcile enqueue summary",
        ),
        (
            "/nodes/{node_id}/network-policy:reconcile",
            "Enqueue network-policy reconciliation on one node",
            "Network-policy reconcile enqueue result",
        ),
    ] {
        paths.insert(
            path.to_string(),
            json!({
                "post": {
                    "summary": summary,
                    "responses": {
                        "200": { "description": response },
                        "400": { "description": "Invalid reconcile request" },
                        "404": { "description": "Node not found" }
                    }
                }
            }),
        );
    }
    paths.insert(
        "/nodes/{node_id}/health".to_string(),
        json!({
            "get": {
                "summary": "Read the latest cached node health publication",
                "responses": {
                    "200": { "description": "Node health" },
                    "404": { "description": "Node not found" }
                }
            }
        }),
    );
    paths.insert(
        "/nodes/{node_id}/drain-v2-preview".to_string(),
        json!({
            "get": {
                "summary": "Check v2 drain readiness without changing the worker; not permission to terminate",
                "parameters": [
                    { "name": "node_id", "in": "path", "required": true, "schema": { "type": "string", "format": "uuid" } }
                ],
                "description": "Combines a complete worker inventory and drain plan with a read-only control-plane snapshot. Missing, unstable, or incomplete evidence is UNKNOWN, even when a blocker is already known. CLEAN describes this worker only and does not check the cluster evacuation cap; :drain can still return 409 with code drain_v2_evacuation_cap. The result is a dated observation: the worker can accept new work after this check. The live drain report and termination guard remain authoritative.",
                "responses": {
                    "200": { "description": "The node answered. The check uses the entire receipt and pages through all node references in one read-only snapshot. Verdict clean or not_clean is a complete readiness observation: checked_at (UTC), typed reasons (code, source, optional sandbox_id and detail), and the number of verified unclaimed warm-pool VMs that can be evicted. The orphan_inventory_coverage object distinguishes enumerated and confirmed absent gateway_run_dirs and root_forward_chain. The chain's scope is only the root network namespace. Coverage says each was walked or proven absent; it is not an inventory of their contents, and enumerated does not mean clean: the evidence carries no findings for gateway run directories, root forward-chain rules, network namespaces or cgroups. Findings for those would need new finding codes; this check treats a finding code it doesn't know as invalid evidence, and coverage never means clean contents. not_clean lists only blockers. Verdict unknown means the admin API rejected evidence that cannot establish readiness, from the node's receipt or from the control-plane snapshot: missing or unrecognized orphan inventory coverage (orphan_inventory_incomplete), or invalid evidence (invalid_evidence, such as an unparseable row or the node's Kubernetes name or UID not recorded); error says so and reason names the first code of the kind that decided the answer, never a blocker. Keeps the evacuated, pending, and blocked arrays; when the verdict is unknown, blocked lists the reason that decided it first, then the node's own entries, so a client that reads only blocked never sees an empty report. Ordinary evacuation work can be pending when clean." },
                    "409": { "description": "UNKNOWN: activity is in flight, evidence changed (including a failed preview carrying the node's recheck_required signal, reason node_preview_failed), a drain is recorded (reason drain_v2_in_progress or non_v2_drain_in_progress), or the node is sealed with no recorded drain (reason orphaned_seal). See docs/troubleshooting.md for orphaned seal recovery." },
                    "400": { "description": "Not a worker node" },
                    "404": { "description": "Node not found" },
                    "500": { "description": "UNKNOWN: internal error, such as a failed database read" },
                    "501": { "description": "UNKNOWN: the node does not implement the preview RPC or did not return a full evidence receipt (reason node_version_unsupported). A successful legacy report does not prove readiness." },
                    "503": { "description": "UNKNOWN: the node gave no usable evidence: it could not be reached or did not answer in time (reason node_unreachable), answered without a report (node_report_missing), or failed the preview (node_preview_failed, including a failure carrying the node's orphan_inventory_incomplete signal; one carrying recheck_required is a 409); refusals lists what :drain would refuse the node for. Also another preview in progress (reason node_busy, with Retry-After), or a database timeout (database_timeout) or concurrent change that prevented a complete read. The overall preview is bounded to 60 seconds. The preview never answers 502 or 504." }
                }
            }
        }),
    );
    paths.insert(
        "/nodes/templates".to_string(),
        json!({
            "get": {
                "summary": "List cached template inventory per node",
                "responses": {
                    "200": { "description": "Node template inventory list" }
                }
            }
        }),
    );
    paths.insert(
        "/nodes/{node_id}/template-pulls".to_string(),
        json!({
            "post": {
                "summary": "Pull a template build from another node into a direct/self-managed node",
                "responses": {
                    "200": { "description": "Template pull result" },
                    "404": { "description": "Node not found" },
                    "500": { "description": "The node failed the RPC (gRPC Internal, Unknown, DataLoss, PermissionDenied, Unauthenticated, AlreadyExists or OutOfRange); the RPC's outcome is unknown, so it may have been applied (gRPC Unavailable, DeadlineExceeded, Cancelled or ResourceExhausted; Unavailable also covers a node that could not be reached at all); or an internal error such as a node with no node_api_endpoint. GET /nodes/templates shows the inventory the node last published, which this error does not update: before repeating the request, wait for the node's next template-inventory publish (its periodic reconciliation sends one; POST /nodes:reconcile with node_ids [node_id] and facets [\"template-inventory\"] asks for one sooner) and check the template there" },
                    "501": { "description": "Not available on the active substrate, or the node does not implement the RPC" },
                    "503": { "description": "The node refused the RPC before acting and may accept it later (gRPC Aborted: another operation holds the template or build), or a database lock timeout. Never 502 or 504." }
                }
            }
        }),
    );
    paths.insert(
        "/nodes/{node_id}/templates/{template_name}".to_string(),
        json!({
            "delete": {
                "summary": "Delete a template or template build from one direct/self-managed node",
                "responses": {
                    "204": { "description": "Deleted" },
                    "404": { "description": "Node or template not found" },
                    "500": { "description": "The node failed the RPC (gRPC Internal, Unknown, DataLoss, PermissionDenied, Unauthenticated, AlreadyExists or OutOfRange); the RPC's outcome is unknown, so it may have been applied (gRPC Unavailable, DeadlineExceeded, Cancelled or ResourceExhausted; Unavailable also covers a node that could not be reached at all); or an internal error such as a node with no node_api_endpoint. GET /nodes/templates shows the inventory the node last published, which this error does not update: before repeating the request, wait for the node's next template-inventory publish (its periodic reconciliation sends one; POST /nodes:reconcile with node_ids [node_id] and facets [\"template-inventory\"] asks for one sooner) and check the template there" },
                    "501": { "description": "Not available on the active substrate, or the node does not implement the RPC" },
                    "503": { "description": "The node refused the RPC before acting and may accept it later (gRPC Aborted: another operation holds the template or build), or a database lock timeout. Never 502 or 504." }
                }
            }
        }),
    );
}

fn insert_template_admin_paths(paths: &mut Map<String, Value>) {
    paths.insert(
        "/system-templates/{template}/builds".to_string(),
        json!({
            "post": {
                "summary": "Build seed or code-runtime using the recipe embedded in the deployed API",
                "description": "Requires a managing-organization administrator. Publishes an immutable digest; publish_tags explicitly assigns mutable tags. For code-runtime, base defaults to seed:latest and is resolved to an exact digest before dispatch. Poll /templates/{template}/builds/{job_id} until succeeded, failed, or publish_failed.",
                "parameters": [
                    { "name": "template", "in": "path", "required": true, "schema": { "type": "string", "enum": ["seed", "code-runtime"] } },
                    { "name": "Idempotency-Key", "in": "header", "required": false, "schema": { "type": "string" }, "description": "Optional. A repeat with the same key and body within 24 hours returns the original job instead of starting another; the same key with a different body answers 409. A repeat answers a retryable 409 while the first request may still be submitting. It answers a non-retryable 409 once the API has recorded that the first request failed without proof that the builder did not take the build, and in any case 15 minutes after the key was reserved; its reserved_at detail names when the key was reserved, and job_id the job when the builder named one. The build may have started and may still be running, so check Template Releases (/template-releases) or the build's status before submitting again with a new key. The key is freed for a retry only when the builder certainly did not take the build. Send the header only once every API replica runs a release that honours it: older ones ignore it" }
                ],
                "requestBody": {
                    "required": true,
                    "content": { "application/json": { "schema": {
                        "type": "object",
                        "additionalProperties": false,
                        "properties": {
                            "base": { "type": ["string", "null"], "description": "Seed reference for code-runtime only; defaults to seed:latest" },
                            "force": { "type": "boolean", "default": false, "description": "Accepted for compatibility and ignored" },
                            "publish_tags": { "type": "array", "items": { "type": "string" }, "default": [] }
                        }
                    }, "example": { "publish_tags": ["latest"] } } }
                },
                "responses": {
                    "202": { "description": "Build accepted", "content": { "application/json": { "schema": {
                        "type": "object", "required": ["job_id", "template_name"],
                        "properties": { "job_id": { "type": "string" }, "template_name": { "type": "string" } }
                    } } } },
                    "400": { "description": "Unknown system template, malformed JSON, unsupported base selection, or invalid tag" },
                    "422": { "description": "Invalid JSON field values, malformed base reference, or unknown request fields", "content": {
                        "text/plain": { "schema": { "type": "string" } }
                    } },
                    "403": { "description": "Caller is not a managing-organization administrator" },
                    "404": { "description": "Seed base release unavailable" },
                    "409": { "description": "Template belongs to another organization or is deleting or deleted, or Idempotency-Key was already used with a different body, or its first build is still being submitted (retryable), or its outcome is unknown (see Idempotency-Key)" },
                    "503": { "description": "Builder unavailable" }
                }
            }
        }),
    );
    paths.insert(
        "/templates".to_string(),
        json!({
            "get": {
                "summary": "List templates visible to the admin caller",
                "responses": { "200": { "description": "Template list" } }
            },
            "post": {
                "summary": "Create or upsert a template definition",
                "responses": {
                    "201": { "description": "Template" },
                    "400": { "description": "Invalid template" }
                }
            }
        }),
    );
    paths.insert(
        "/templates/{template_name}".to_string(),
        json!({
            "get": {
                "summary": "Get a template definition",
                "responses": {
                    "200": { "description": "Template" },
                    "404": { "description": "Template not found" }
                }
            },
            "patch": {
                "summary": "Update template metadata or default network policy",
                "responses": {
                    "200": { "description": "Template" },
                    "409": { "description": "Generation mismatch" }
                }
            },
            "delete": {
                "summary": "Enqueue template deletion and reconcile node-local copies",
                "parameters": [
                    { "name": "template_name", "in": "path", "required": true, "schema": { "type": "string" } },
                    { "name": "Idempotency-Key", "in": "header", "required": true, "schema": { "type": "string" } }
                ],
                "responses": {
                    "202": { "description": "Delete operation enqueued" },
                    "400": { "description": "Invalid idempotency key" },
                    "404": { "description": "Template not found" },
                    "409": { "description": "Idempotency conflict, the template is still in use by warm pools, or a concurrent admin write (retry)" }
                }
            }
        }),
    );
    paths.insert(
        "/templates/{template_name}/builds".to_string(),
        json!({
            "get": {
                "summary": "List a template's recent build jobs",
                "description": "Newest first. Each entry carries the job's recorded builder and created_at, and the state, content_hash (on success) and error (on failure) its builder reports now; when the builder cannot report the job, state is null and status_error says why.",
                "parameters": [
                    { "name": "template_name", "in": "path", "required": true, "schema": { "type": "string" } },
                    { "name": "limit", "in": "query", "schema": { "type": "integer", "minimum": 1, "maximum": 50, "default": 20 } }
                ],
                "responses": {
                    "200": { "description": "Build jobs; empty for a template with none" },
                    "400": { "description": "Invalid limit" },
                    "404": { "description": "Template not found" }
                }
            },
            "post": {
                "summary": "Start a template build through the selected builder node",
                "description": "Requires a managing-organization administrator. recipe.origin sets exactly one of from_template, from_scratch, or from_oci_image. from_oci_image takes an image reference and an optional base template for guest services. The default seed may be selected by image distribution. The seed template accepts only its default selector (latest), not a digest or another tag. The image's ENTRYPOINT and CMD are ignored, so declare startup apps with a set_runtime step.",
                "parameters": [
                    { "name": "template_name", "in": "path", "required": true, "schema": { "type": "string" } }
                ],
                "responses": {
                    "202": { "description": "Build job accepted" },
                    "400": { "description": "Invalid build recipe" },
                    "409": { "description": "Template is deleting or deleted" },
                    "503": { "description": "Builder unavailable" }
                }
            }
        }),
    );
    paths.insert(
        "/templates/{template_name}/builds/{job_id}".to_string(),
        json!({
            "get": {
                "summary": "Get template build job status",
                "parameters": [
                    { "name": "template_name", "in": "path", "required": true, "schema": { "type": "string" } },
                    { "name": "job_id", "in": "path", "required": true, "schema": { "type": "string" } }
                ],
                "responses": {
                    "200": { "description": "Build job status" },
                    "404": { "description": "Build job not found" },
                    "503": { "description": "Builder unavailable" }
                }
            }
        }),
    );
    paths.insert(
        "/templates/{template_name}/base-snapshot-policy".to_string(),
        json!({
            "get": {
                "summary": "Get desired base-snapshot policy for a template",
                "responses": { "200": { "description": "Base-snapshot policy" } }
            },
            "patch": {
                "summary": "Update desired base-snapshot policy for a template",
                "responses": { "200": { "description": "Base-snapshot policy" } }
            }
        }),
    );
    paths.insert(
        "/templates/{template_name}/base-snapshot-policy:reconcile".to_string(),
        json!({
            "post": {
                "summary": "Enqueue base-snapshot policy reconciliation for a template",
                "responses": { "202": { "description": "Reconcile queued" } }
            }
        }),
    );
    paths.insert(
        "/templates/{template_name}/pool".to_string(),
        json!({
            "get": {
                "summary": "Get template warm-pool policy and observed status",
                "responses": { "200": { "description": "Template pool status" } }
            },
            "post": {
                "summary": "Create or update a template warm-pool policy",
                "responses": { "200": { "description": "Template pool policy" } }
            },
            "delete": {
                "summary": "Delete a template warm-pool policy",
                "responses": { "204": { "description": "Deleted" } }
            }
        }),
    );
    paths.insert(
        "/template-releases".to_string(),
        json!({
            "get": {
                "summary": "List template releases and tags",
                "responses": { "200": { "description": "Template release list" } }
            }
        }),
    );
    paths.insert(
        "/template-releases/{release_id}".to_string(),
        json!({
            "delete": {
                "summary": "Delete a template release",
                "responses": {
                    "204": { "description": "Deleted" },
                    "409": { "description": "Release is still referenced" }
                }
            }
        }),
    );
    paths.insert(
        "/template-releases/{release_id}/tag".to_string(),
        json!({
            "put": {
                "summary": "Move or create a template release tag",
                "description": "Omit expected_current_release_id to move the tag unconditionally. Set it to a release id to move the tag only while it points at that release, or to null to create the tag only if it does not exist yet; the check and the move are one transaction. The admin audit log entry for the move names the release the tag pointed at before it (previous_release_id, empty when the move created the tag).",
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": {
                                "type": "object",
                                "additionalProperties": false,
                                "required": ["tag"],
                                "properties": {
                                    "tag": { "type": "string" },
                                    "expected_current_release_id": { "type": ["string", "null"], "format": "uuid", "description": "Compare-and-set precondition on the tag's current release; null requires that the tag not exist" }
                                }
                            }
                        }
                    }
                },
                "responses": {
                    "200": { "description": "Template release" },
                    "404": { "description": "Release not found or its template is not present" },
                    "409": { "description": "The tag changed concurrently; read it again and retry" },
                    "412": { "description": "The tag does not point at expected_current_release_id. details carries current_release_id when the tag exists" }
                }
            }
        }),
    );
    paths.insert(
        "/template-releases/{release_id}/tags/{tag}".to_string(),
        json!({
            "delete": {
                "summary": "Delete one template release tag",
                "responses": { "204": { "description": "Deleted" } }
            }
        }),
    );
}

fn insert_warm_pool_policy_paths(paths: &mut Map<String, Value>) {
    paths.insert(
        "/warm-pool-policies".to_string(),
        json!({
            "get": {
                "summary": "List default warm-pool policies",
                "responses": { "200": { "description": "Warm-pool policy list" } }
            },
            "put": {
                "summary": "Create or update a default warm-pool policy",
                "responses": { "200": { "description": "Warm-pool policy" } }
            }
        }),
    );
    paths.insert(
        "/warm-pool-policy-capabilities".to_string(),
        json!({
            "get": {
                "summary": "Get configured warm-pool policy capabilities",
                "responses": { "200": { "description": "Warm-pool policy capabilities" } }
            }
        }),
    );
}

fn insert_admin_sandbox_create_paths(paths: &mut Map<String, Value>) {
    paths.insert(
        "/sandboxes".to_string(),
        json!({
            "get": {
                "summary": "List sandboxes across every organization",
                "description": "Newest first by created_at, then id. Without cursor the response is a bare array of at most limit sandboxes; with no filter, it is followed by the sandboxes nodes report that have no sandbox row. Unknown parameters are then ignored, as before paging existed. Pass cursor, empty for the first page, to page: the response is then {sandboxes, next_cursor}, with next_cursor null on the last page. The limit and the estimated byte budget apply to the rows from the database, and the first such row is kept even when it is larger than the budget. The rows nodes report without a database row are all appended to the first unfiltered page, outside those bounds. The estimate does not count each row's network policy. With cursor, an unknown parameter answers 400. Each page reads the current matching rows strictly below the supplied (created_at, id) position. Paging is not a snapshot: concurrent changes can affect membership. Keep the filters unchanged between pages. Filters, org_id included, combine and leave out the node-reported rows. A filter parameter given empty, except org_id, is unset. A malformed parameter answers 400 with an error message, with or without cursor, rather than being ignored: a node_id that is not a UUID, such as a node name, or an assigned that is not true or false, such as 1, is refused instead of matching every sandbox.",
                "parameters": [
                    { "name": "limit", "in": "query", "required": false, "description": "1 to 5000, default 1000", "schema": { "type": "integer" } },
                    { "name": "cursor", "in": "query", "required": false, "description": "Opaque; empty for the first page, then the previous page's next_cursor", "schema": { "type": "string" } },
                    { "name": "org_id", "in": "query", "required": false, "schema": { "type": "string" } },
                    { "name": "lifecycle", "in": "query", "required": false, "description": "Comma-separated values of the stored lifecycle, including deleted. No response field shows the stored lifecycle: lifecycle and status report the node's observed status when there is one, so a row can show another value.", "schema": { "type": "string" } },
                    { "name": "template", "in": "query", "required": false, "description": "The sandbox row's own template. A row without one does not match, although the response's template, like the spaced-version count, falls back to the template its node reports.", "schema": { "type": "string" } },
                    { "name": "node_id", "in": "query", "required": false, "description": "The node the response reports as active_node_id: a sandbox's current Direct route node when it has a route, whatever its row records, else the node its row records", "schema": { "type": "string", "format": "uuid" } },
                    { "name": "assigned", "in": "query", "required": false, "description": "true for sandboxes the response reports with an active_node_id, false for those without; false cannot be combined with node_id. Like every filter, it lists sandbox rows only, so false leaves out the node-reported pool slots and observed-local sandboxes that the unfiltered list appends, although they report no active_node_id", "schema": { "type": "boolean" } },
                    { "name": "user_id", "in": "query", "required": false, "schema": { "type": "string" } },
                    { "name": "created_after", "in": "query", "required": false, "description": "RFC 3339; exclusive", "schema": { "type": "string" } },
                    { "name": "created_before", "in": "query", "required": false, "description": "RFC 3339; exclusive, later than created_after", "schema": { "type": "string" } },
                    { "name": "prefix", "in": "query", "required": false, "description": "Case-sensitive name prefix, or an ID prefix with optional sbx_ and dashes where a UUID has them. Like every filter, it searches sandbox rows only: the node-reported pool slots and observed-local sandboxes never match, whatever their ID", "schema": { "type": "string" } },
                    { "name": "search", "in": "query", "required": false, "description": "Matches a sandbox whose ID ends or starts with the text's hex digits. The text is trimmed; empty or blank, it is unset. After an optional sbx_ in either case and with its dashes left out, it must be 4 to 32 hex digits in either case, or the request answers 400. IDs that end with them match, such as the last eight digits the console labels a sandbox with, and from 8 digits IDs that start with them too (a UUIDv7 starts with its creation time, so fewer digits would match days of sandboxes); a full ID matches itself. It does not match names: use prefix, a case-sensitive name prefix. Combines with prefix and the other filters, and like them leaves out the node-reported rows. A server that predates this parameter answers 400 for it when cursor is set and ignores it otherwise", "schema": { "type": "string" } }
                ],
                "responses": {
                    "200": { "description": "Sandbox array, or {sandboxes, next_cursor} when cursor is set. Each sandbox carries user_email, the email its owner (user_id) has when the list is read, null on the node-reported rows and for a sandbox owned by a federated user; and resource_type, which is pool_slot for a node-reported sandbox its node reports as a pool member or that a warm-pool slot reserves, with pool_id naming that warm pool, the id of its GET /warm-pools entry, when it is a Kubernetes slot, null otherwise" },
                    "400": { "description": "Invalid cursor or filter" }
                }
            },
            "post": {
                "summary": "Enqueue a sandbox create under an arbitrary organization ({org_id, user_id?, sandbox})",
                "parameters": [
                    { "name": "Idempotency-Key", "in": "header", "required": true, "schema": { "type": "string" } }
                ],
                "responses": {
                    "202": { "description": "Create operation enqueued" },
                    "400": { "description": "Owner user missing or not in the organization" },
                    "404": { "description": "Organization not found" },
                    "409": { "description": "Idempotency conflict" }
                }
            }
        }),
    );
    paths.insert(
        "/sandboxes/spaced-versions".to_string(),
        json!({
            "get": {
                "summary": "Count sandboxes by template, spaced version and status",
                "description": "The tally of the full sandbox list. Every row whose status is not deleted is grouped by the fields the list response shows for it: template, spaced_version (null before its node reports one), status (the node's observed status, else the stored lifecycle) and resource_type. Without org_id this includes the rows nodes report with no sandbox row, such as warm-pool slots, as the unscoped list does. Unknown parameters answer 400.",
                "parameters": [
                    { "name": "org_id", "in": "query", "required": false, "schema": { "type": "string" } }
                ],
                "responses": {
                    "200": { "description": "Object with counts (template, spaced_version, status, resource_type, count)" },
                    "400": { "description": "Invalid org_id or unknown parameter" }
                }
            }
        }),
    );
    paths.insert(
        "/sandboxes/{sandbox_id}".to_string(),
        json!({
            "get": {
                "summary": "Get a sandbox in any organization",
                "parameters": [
                    { "name": "sandbox_id", "in": "path", "required": true, "description": "sbx_<uuid>, a dashed or undashed UUID in either case, or the sandbox pod name (space-sbx-<undashed uuid>, optionally with its -g<generation> suffix); surrounding whitespace is ignored", "schema": { "type": "string" } }
                ],
                "responses": {
                    "200": { "description": "Sandbox, in the list's shape, user_email and pool_id included" },
                    "400": { "description": "Invalid sandbox id" },
                    "404": { "description": "Sandbox not found" }
                }
            },
            "patch": {
                "summary": "Enqueue a sandbox update (network policy, auto-lifecycle, metadata) under the sandbox's owning organization",
                "parameters": [
                    { "name": "sandbox_id", "in": "path", "required": true, "description": "sbx_<uuid>, a dashed or undashed UUID in either case, or the sandbox pod name (space-sbx-<undashed uuid>, optionally with its -g<generation> suffix); surrounding whitespace is ignored", "schema": { "type": "string" } },
                    { "name": "Idempotency-Key", "in": "header", "required": true, "schema": { "type": "string" } }
                ],
                "responses": {
                    "202": { "description": "Update operation enqueued" },
                    "400": { "description": "Invalid sandbox id, immutable resource, or idempotency key" },
                    "404": { "description": "Sandbox not found" },
                    "409": { "description": "Idempotency conflict" }
                }
            }
        }),
    );
}

fn insert_org_master_key_paths(paths: &mut Map<String, Value>) {
    paths.insert(
        "/orgs/{org_id}/master-key".to_string(),
        json!({
            "get": {
                "summary": "Get the organization's active master key (null when unset)",
                "responses": {
                    "200": { "description": "Active OrgMasterKey or null" },
                    "404": { "description": "Organization not found" }
                }
            }
        }),
    );
}

fn insert_identity_profile_paths(paths: &mut Map<String, Value>) {
    if let Some(user) = paths
        .get_mut("/users/{user_id}")
        .and_then(Value::as_object_mut)
    {
        user.insert(
            "patch".to_string(),
            json!({
                "summary": "Update a user's profile",
                "responses": {
                    "200": { "description": "User" },
                    "403": { "description": "Caller cannot update this user" },
                    "404": { "description": "User not found" },
                    "409": { "description": "Another user has the email; reason is email_in_use" }
                }
            }),
        );
    }
}

fn insert_debug_paths(paths: &mut Map<String, Value>) {
    paths.insert(
        "/debug/sandbox/{sandbox_id}".to_string(),
        json!({
                "get": {
                    "summary": "Read one sandbox's control-plane diagnostics",
                    "description": "Requires a managing-organization administrator. Every section is present; a section whose source failed is { error, data: null }. resources.env lists the sandbox's environment variable names, not values: each name maps to null.",
                    "parameters": [
                        { "name": "sandbox_id", "in": "path", "required": true, "schema": { "type": "string", "format": "uuid" } }
                    ],
                    "responses": {
                        "200": { "description": "Sandbox diagnostics" },
                        "403": { "description": "Caller is not a managing-organization administrator" },
                        "404": { "description": "Sandbox not found" }
                    }
                }
            }),
    );
}

fn insert_audit_event_paths(paths: &mut Map<String, Value>) {
    paths.insert(
        "/audit-events".to_string(),
        json!({
            "get": {
                "summary": "List persisted admin request audit events",
                "description": "Every admin write, and the reads that name a target (the sandbox snapshot list). target_org_id, target_type (api_key or sandbox), target_id and target_user_id name what the request acted on once it resolved; they are null otherwise.",
                "parameters": [
                    { "name": "limit", "in": "query", "required": false, "schema": { "type": "integer", "minimum": 1, "maximum": 250 } }
                ],
                "responses": {
                    "200": { "description": "Audit event list" },
                    "400": { "description": "Invalid pagination limit" },
                    "403": { "description": "Caller is not a managing organization admin" }
                }
            }
        }),
    );
}

fn insert_rate_limit_paths(paths: &mut Map<String, Value>) {
    let content = json!({ "application/json": { "schema": {
        "type": "object",
        "required": ["limits", "version", "default_rps"],
        "properties": {
            "limits": { "type": ["string", "null"] },
            "version": { "type": ["string", "null"] },
            "updated_by": { "type": ["string", "null"] },
            "updated_at": { "type": ["string", "null"] },
            "default_rps": { "type": "number" },
            "routes": {
                "description": "Suggested override keys for native, E2B, session and documentation routes across public and shared hosts. Use each METHOD /path key verbatim. Preserve saved keys outside this list.",
                "type": "array",
                "items": { "type": "string" },
                "uniqueItems": true,
                "readOnly": true
            }
        }
    } } });
    paths.insert(
        "/rate-limits".to_string(),
        json!({
            "get": {
                "summary": "Read the cluster's request-rate limits",
                "description": "Requires a managing-organization administrator. limits is the SPACE_API_REQUEST_RATE_LIMITS document the API pods read at startup, null when none is stored (every route gets default_rps); version is what a replace must send back.",
                "responses": {
                    "200": { "description": "Stored limits and suggested route keys.", "content": content },
                    "403": { "description": "Caller is not a managing-organization administrator" },
                    "404": { "description": "This deployment keeps its limits outside the admin API" }
                }
            },
            "put": {
                "summary": "Replace the request-rate limits and rotate the API pods",
                "description": "Requires a managing-organization administrator. Stores limits only if the stored version still equals version (null: nothing stored yet), stamps who saved it and when, then restarts the API Deployments so every replica reads it. A 503 after the store says the limits were saved but a rotation failed; saving again retries it.",
                "requestBody": {
                    "required": true,
                    "content": { "application/json": { "schema": {
                        "type": "object",
                        "additionalProperties": false,
                        "required": ["limits"],
                        "properties": {
                            "limits": { "type": "string", "description": "A JSON object from route key to requests per second, plus an optional default" },
                            "version": { "type": ["string", "null"] }
                        }
                    } } }
                },
                "responses": {
                    "200": { "description": "Same limits and routes as GET, with the new version. The API Deployments are rotating.", "content": content },
                    "400": { "description": "The limits do not parse" },
                    "403": { "description": "Caller is not a managing-organization administrator" },
                    "404": { "description": "This deployment keeps its limits outside the admin API" },
                    "409": { "description": "The limits changed since version" },
                    "503": { "description": "Kubernetes refused the store or a rotation" }
                }
            }
        }),
    );
}

/// An execution environment reference, as a schema.
fn environment_ref_schema() -> Value {
    json!({
        "type": "string",
        "pattern": "^(sha256|blake3):[0-9a-f]{64}$",
        "description": "Execution environment reference"
    })
}

/// What `support::parse_if_match_generation` accepts: a generation, bare or
/// in one balanced pair of quotes.
const IF_MATCH_GENERATION_PATTERN: &str = r#"^([0-9]+|"[0-9]+")$"#;

/// An optional `If-Match` header carrying a generation, optionally quoted,
/// described by `description`.
fn if_match_param(description: &str) -> Value {
    json!({
        "name": "If-Match",
        "in": "header",
        "required": false,
        "schema": { "type": "string", "pattern": IF_MATCH_GENERATION_PATTERN },
        "description": description
    })
}

fn insert_runtime_environment_paths(paths: &mut Map<String, Value>) {
    let environment_ref = environment_ref_schema();
    let reason = json!({
        "type": "string",
        "minLength": 1,
        "maxLength": PolicyChangeReason::MAX_CHARS,
        "description": "Why the policy changed. Recorded with the caller on the policy row, and on the environment's state row when the write changes it."
    });
    let if_match = if_match_param(
        "The policy generation the caller last read, optionally quoted. The write applies only at that generation, compared under the policy row lock; absent, it's unconditional.",
    );
    paths.insert(
        "/runtime-environments".to_string(),
        json!({
            "get": {
                "summary": "Get the cluster execution environment policy",
                "description": "The generation, the default environment, the legacy unbound permission, and every environment with a state, each with who last changed it and why. A null default or legacy permission means nodes keep their configured one. updated_at is trigger-maintained and isn't policy history.",
                "responses": {
                    "200": { "description": "Object with generation, default_environment_ref, legacy_unbound_allowed, last_change and environments (environment_ref, state, executes, is_default, memory_retired, memory_last_change, last_change)" },
                    "403": { "description": "Managing organization administrator required" },
                    "500": { "description": "A stored policy value this server can't read; the error names it" }
                }
            }
        }),
    );
    paths.insert(
        "/runtime-environments/default".to_string(),
        json!({
            "put": {
                "summary": "Set the cluster default execution environment",
                "parameters": [if_match.clone()],
                "description": "Records the environment as allowed if it isn't already and increments the generation in the same transaction. The previous default stays allowed, and an environment with memory_retired true must be unretired first. The default can be replaced but never cleared. The first default starts narrowing nodes to the environments that execute, so it needs strand: true while sandboxes, or template releases in use (tagged or pinned by an enabled pool config), are bound to an environment with no state or one that doesn't execute, or while any sandbox's environment can't be told; mark the environments to keep allowed first. It also needs strand: true while an unfinished template runtime upgrade campaign moves an environment it stops. Replacing the default needs strand: true when any deprecated or blocked environment with memory_retired true lacks a certified upgrade_edges entry to the new default. No check yet that every node can run the new default: a node that applies the policy is to refuse a default it hasn't installed and verified.",
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": {
                                "type": "object",
                                "additionalProperties": false,
                                "required": ["environment_ref", "reason"],
                                "properties": {
                                    "environment_ref": environment_ref,
                                    "reason": reason,
                                    "strand": {
                                        "type": "boolean",
                                        "default": false,
                                        "description": "Set the first default even though work may depend on an environment it stops or an unfinished template runtime upgrade campaign moves one, or replace the default even though a deprecated or blocked memory-retired environment lacks a certified upgrade edge to the new default."
                                    }
                                }
                            }
                        }
                    }
                },
                "responses": {
                    "200": { "description": "Object with the new generation and default_environment_ref" },
                    "400": { "description": "Invalid body, environment reference or reason" },
                    "403": { "description": "Managing organization administrator required" },
                    "409": { "description": "The environment is blocked, has memory_retired true, or has a stored state this server doesn't recognize, a deprecated or blocked memory-retired environment lacks a certified upgrade edge to the new default, the first default would stop work (at_risk carries the environments and counts), or an unfinished template runtime upgrade campaign moves an environment it stops (with at_risk when it would stop work too, since strand: true waives both)" },
                    "412": { "description": "If-Match named a generation other than the policy's current one; nothing changed" }
                }
            }
        }),
    );
    paths.insert(
        "/runtime-environments/{environment_ref}/state".to_string(),
        json!({
            "put": {
                "summary": "Set an execution environment's state",
                "description": "allowed and deprecated execute; blocked never executes. Increments the generation in the same transaction. The default must stay allowed, promoting a memory-retired environment back to allowed requires unretiring its memory first, and blocking requires a cluster default. Blocking an environment that still has sandboxes, or template releases in use (a tag points to it or an enabled pool config pins it), bound to it, or while any sandbox has no environment binding, an unreadable one, or no binding record, needs strand: true: unbound legacy work executes as the environment it matches, which the server can't resolve, and a sandbox with no observation from its node may be bound to this one. In-use releases with no or an unreadable binding gate too, since new creates from them may run on the environment that stops. Other template releases, and sandboxes that can't run again (deleting, or failed with no live evidence and nothing the repair loop could revert to), are reported in at_risk but don't require strand. Blocking an environment that already doesn't execute (blocked, or with no state under a default) normally needs no strand; if another policy write lands while the block waits, the check runs in full. The counts are read just before the write and sandboxes keep changing, so strand is an acknowledgement, not a guarantee. Blocking also needs strand: true while an unfinished template runtime upgrade campaign moves the environment's releases, since a block mid-campaign stops the releases the campaign hasn't given a twin on its target yet; as for bound work, not when the environment already doesn't execute.",
                "parameters": [
                    { "name": "environment_ref", "in": "path", "required": true, "schema": environment_ref.clone() },
                    if_match.clone()
                ],
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": {
                                "type": "object",
                                "additionalProperties": false,
                                "required": ["state", "reason"],
                                "properties": {
                                    "state": { "type": "string", "enum": ["allowed", "deprecated", "blocked"] },
                                    "reason": reason.clone(),
                                    "strand": {
                                        "type": "boolean",
                                        "default": false,
                                        "description": "Block even though work may still depend on the environment: work bound to it, a sandbox whose environment can't be told, or an unfinished template runtime upgrade campaign moving it. Only accepted with state blocked."
                                    }
                                }
                            }
                        }
                    }
                },
                "responses": {
                    "200": { "description": "Object with the new generation, environment_ref and state" },
                    "400": { "description": "Invalid body, environment reference, state or reason, or strand without blocked" },
                    "403": { "description": "Managing organization administrator required" },
                    "409": { "description": "The environment is the default, promoting to allowed requires unretiring checkpoint memory first, blocking needs a default first, work may still be bound to it (at_risk carries the environments and counts), or an unfinished template runtime upgrade campaign still moves it (with at_risk when work is bound to it too, since strand: true waives both)" },
                    "412": { "description": "If-Match named a generation other than the policy's current one; nothing changed" }
                }
            }
        }),
    );
    paths.insert(
        "/runtime-environments/restore-upgrade".to_string(),
        json!({
            "get": {
                "summary": "Get whether suspended sandboxes may restore onto a newer execution environment",
                "description": "state is enabled or paused; paused also covers a cluster that never enabled it and one whose schema predates the flag. generation is the policy generation the flag was read at, in the same snapshot, so it's a valid If-Match for a later write. policy_last_change is the policy row's last change by any policy write, not only this flag's, and null at the bootstrap generation. Nothing on the restore path reads the flag yet.",
                "responses": {
                    "200": { "description": "Object with state (enabled or paused), enabled, generation and a nullable policy_last_change (updated_at, updated_by_user_id, reason)" },
                    "403": { "description": "Managing organization administrator required" },
                    "500": { "description": "The policy row is missing or a stored policy value this server can't read; the error names it" },
                    "503": { "description": "The read lost a lock race; retry the request" }
                }
            },
            "put": {
                "summary": "Enable or pause restores onto a newer execution environment",
                "description": "Writes the flag on the policy row and increments the generation in the same transaction, recording the caller and reason, and queues a reconcile on every node so their applied generation catches up. Writing the value already stored still increments the generation. action=enable requires If-Match; action=pause doesn't, so a pause always goes through, but one that names a generation is refused at any other.",
                "parameters": [if_match.clone()],
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": {
                                "type": "object",
                                "additionalProperties": false,
                                "required": ["action", "reason"],
                                "properties": {
                                    "action": { "type": "string", "enum": ["enable", "pause"] },
                                    "reason": reason.clone()
                                }
                            }
                        }
                    }
                },
                "responses": {
                    "200": { "description": "Object with the new state, enabled and generation" },
                    "400": { "description": "Invalid body, action, reason or If-Match" },
                    "403": { "description": "Managing organization administrator required" },
                    "409": { "description": "The write conflicted with a concurrent admin write; nothing changed, retry the request" },
                    "412": { "description": "If-Match named a generation other than the policy's current one; nothing changed" },
                    "428": { "description": "action=enable without If-Match; nothing changed" },
                    "500": { "description": "The policy row is missing, the stored config isn't an object (repair it by hand), or the write or its audit event failed; nothing changed, except when the commit itself failed, when the write may have landed: read the status again before retrying" },
                    "503": { "description": "The flag's schema migration hasn't been applied yet, or the write lost a lock race; nothing changed, retry the request" }
                }
            }
        }),
    );
    paths.insert(
        "/runtime-environments/{environment_ref}/memory".to_string(),
        json!({
            "put": {
                "summary": "Retire or unretire an execution environment's checkpoint memory",
                "description": "Retiring checkpoint memory requires the Kubernetes substrate, SPACE_MEMORY_DROP_ENABLED, disk-pinned suspended cold-boot support in this build (DISK_PINNED_RESTORE_SUPPORTED, currently false so action=retire answers 409 until restore-time memory-drop enforcement and disk-pinned suspended cold boot land), a cluster default with a certified upgrade_edges entry from this environment, deprecated state, zero in-use template releases bound to the environment, and full restore-time memory-drop coverage over every runnable sandbox attributed to the environment under the active object-store endpoint policy (plus zero unattributed runnable sandboxes or unattributed in-use template releases unless strand is true). Unretiring is allowed while the environment stays deprecated (even when SPACE_MEMORY_DROP_ENABLED is off, DISK_PINNED_RESTORE_SUPPORTED is false, or on Direct) and refused once blocked. Promoting a memory-retired environment back to allowed or default requires unretiring its memory first.",
                "parameters": [
                    { "name": "environment_ref", "in": "path", "required": true, "schema": environment_ref },
                    if_match
                ],
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": {
                                "type": "object",
                                "additionalProperties": false,
                                "required": ["action", "reason"],
                                "properties": {
                                    "action": { "type": "string", "enum": ["retire", "unretire"] },
                                    "reason": reason,
                                    "strand": { "type": "boolean", "default": false, "description": "Retire even though unattributed runnable sandboxes or unattributed in-use template releases exist (action=retire only). Never waives sandboxes or in-use template releases attributed to the retiring environment." }
                                }
                            }
                        }
                    }
                },
                "responses": {
                    "200": { "description": "Object with the new generation, environment_ref and memory_retired" },
                    "400": { "description": "Invalid body, environment reference, action, reason or strand with action=unretire" },
                    "403": { "description": "Managing organization administrator required" },
                    "409": { "description": "Disk-pinned suspended cold-boot restore isn't enabled in this build (action=retire), no cluster default is set, no certified upgrade edge to the default exists, the environment isn't deprecated (or is already blocked on unretire), in-use template releases may still boot on the environment (template_releases_in_use carries bound and unattributed counts), or runnable sandboxes lack restore-time memory-drop coverage (uncovered carries not_kubernetes, encrypted, node_held, unpinned_or_not_ready and unattributed counts)" },
                    "412": { "description": "If-Match named a generation other than the policy's current one; nothing changed" },
                    "501": { "description": "Not available on the active substrate (action=retire)" },
                    "503": { "description": "SPACE_MEMORY_DROP_ENABLED is off when action is retire, or the memory-retirement schema migration hasn't been applied yet" }
                }
            }
        }),
    );
    paths.insert(
        "/runtime-environments/nodes".to_string(),
        json!({
            "get": {
                "summary": "List each node's published execution policy against the cluster policy",
                "description": "At most 100 nodes, ordered by node UUID, soft-deleted direct nodes excluded. conformance is unknown when a node hasn't published a readable policy or reports it can't read the cluster policy it persisted, conforms when it doesn't allow legacy unbound work the cluster revoked and, once the cluster has a default, its default matches and it executes nothing the cluster doesn't; it diverges otherwise, with the differences. applied_generation is the cluster generation the node reports applying, null for a node on its startup policy or one that can't read the cluster policy it persisted, and applied_current says whether it's the generation compared with. Conformance compares content, so a node behind on generation still conforms when nothing it would change has changed. status_fresh is false when the node's status snapshot is past stale_after. Use next_after as the after cursor; null means the last page.",
                "parameters": [
                    { "name": "after", "in": "query", "schema": { "type": "string", "format": "uuid" } }
                ],
                "responses": {
                    "200": { "description": "Object with generation, default_environment_ref, nodes and a nullable next_after cursor" },
                    "400": { "description": "Invalid cursor (plain-text body)" },
                    "403": { "description": "Managing organization administrator required" }
                }
            }
        }),
    );
    paths.insert(
        "/runtime-environments/population".to_string(),
        json!({
            "get": {
                "summary": "Count sandboxes and template releases per execution environment",
                "description": "Aggregate counts, never a row list. A suspended or restoring sandbox counts under the environment of the snapshot its substrate's restore would pick. On Direct that's the newest full snapshot in any upload state, since restore runs the source node's artifact, or, for a restoring sandbox, the newest from before the restore began. On Kubernetes it's the newest ready full snapshot with a live storage location: while a node drain evacuates the sandbox, the one holding its current local artifact or, with no artifact marker, the newest full snapshot; otherwise, for a suspended sandbox, the one holding its current local artifact or, with no marker, one taken since the last placement, and for a restoring sandbox, the newest from before the restore began. A failed sandbox whose observation the repair loop would read as live (a status other than failed, a pid, or a node assignment) counts under that observation, and one with a live Kubernetes execution but no such observation counts as unrecorded. Otherwise a failed Kubernetes sandbox the repair loop can revert counts under the snapshot it would restore from: its newest ready full snapshot with a live location, the marked one if a current backup holds its marker. Any other failed sandbox can't run again and has no record. Every other sandbox counts under the execution metadata its node last published. unbound counts records with no environment binding, unrecorded counts sandboxes with no record, including suspended ones with no snapshot a restore could pick, and invalid counts bindings this server can't parse. Deletion tombstones aren't counted. Unbound legacy work isn't attributed to the environment it matches.",
                "responses": {
                    "200": { "description": "Object with generation, environments (environment_ref, state, is_default, sandboxes, sandboxes_by_lifecycle, sandboxes_not_runnable, template_releases, template_releases_in_use), unbound, unrecorded and invalid" },
                    "403": { "description": "Managing organization administrator required" }
                }
            }
        }),
    );
}

#[cfg(test)]
mod tests;
