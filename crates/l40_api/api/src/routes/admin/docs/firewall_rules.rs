//! Admin OpenAPI entries for `/firewall-rules`, `/firewall-rollouts`, its
//! rollback and its phase changes.

use pplx_space_firewall_rules_store::{REASON_MAX_CHARS, REPORT_MAX_AGE};
use serde_json::{Map, Value, json};

pub(super) fn insert_firewall_rules_paths(paths: &mut Map<String, Value>) {
    let revision = "A complete firewall rules document: schema_version and the ordered rules, as the firewall rules protocol defines it";
    paths.insert(
        "/firewall-rules".to_string(),
        json!({
            "get": {
                "summary": "Get the adopted firewall rules revision",
                "description": "The revision newly enrolled nodes are assigned, which a push names as expected_adopted_revision_id. A started rollout's candidate isn't adopted, so it isn't returned. Read without a lock: a push compares the precondition again.",
                "responses": {
                    "200": { "description": format!("Object with adopted_revision_id and revision, both null when no revision is adopted. An adopted revision with no rules is {{\"schema_version\":1,\"rules\":[]}}, not null. revision is {revision}, in canonical form.") },
                    "403": { "description": "Managing organization administrator required" },
                    "500": { "description": "The adopted revision can't be read; this is never answered as a first push" }
                }
            }
        }),
    );
    let rollout_id = json!({ "name": "rollout_id", "in": "path", "required": true, "schema": { "type": "string", "format": "uuid" } });
    let rollout = "Object with id, to_revision_id, phase (canary, rolling, paused, completed or aborted), generation, reason, created_at, created_by_user_id, updated_at, updated_by_user_id, finished_at, targets, items, skipped, skips, adopted and awaiting_promotion. targets counts the rollout's items, frozen when it started: a node registered later is never one, and a target whose node is gone still is. Completion skips a pending target whose node is removed (its registration deleted, or its instance fenced for termination by a v2 drain, which only the aws terminator does), issued or not, leaving it pending with a last_error saying so; a draining, drained or terminating node no drain has fenced can still return to service and isn't skipped, so under a v1 drain or the kube-delete or noop terminator it holds the rollout until its registration is deleted. While a rollout is rolling, the controller can also skip a pending target, issued or not, whose registered node has been offline (unreachable or its status stale) for longer than SPACE_FIREWALL_RULES_CONTROLLER_OFFLINE_SKIP_AFTER_SECS past its status going stale, within a per-rollout budget and only while at least half of the rollout's registered targets are online; a skipped target is never leased again, even if its node returns, and completion moves and wakes its node as it does every skipped one. items splits them into unissued (pending, not issued yet), awaiting_proof (pending and issued, still owing proof), in_flight, done and failed. skipped counts the targets a completed rollout skipped, those still pending: none proved to_revision_id, and an unissued one holds whatever its node last accepted; 0 for any other phase. skips splits the skipped targets by reason, in any phase: {node_offline, node_unregistered, node_fenced, unrecorded}. While rolling only node_offline counts, the targets skipped so far; unrecorded counts a completed rollout's skipped targets with no reason, as one completed before reasons were recorded has. A completed rollout with skipped above 0 adopted to_revision_id without proof from those nodes: list them with GET /firewall-rollouts/{rollout_id}/items?phase=pending. adopted says whether to_revision_id is the adopted revision; rollbacks reuse revisions, so it isn't completion: read phase. awaiting_promotion is true for a canary with a done target; promotion may still refuse it if that target's assignment has moved. All read in one snapshot";
    paths.insert(
        "/firewall-rollouts/{rollout_id}".to_string(),
        json!({
            "get": {
                "summary": "Get a firewall rules rollout's progress",
                "description": format!("{rollout}. A phase change takes generation as If-Match. No ETag is sent: leasing a target changes the counts, not the generation. Reading starts no work."),
                "parameters": [rollout_id.clone()],
                "responses": {
                    "200": { "description": "The rollout" },
                    "400": { "description": "Invalid rollout id" },
                    "403": { "description": "Managing organization administrator required" },
                    "404": { "description": "No such rollout" }
                }
            }
        }),
    );
    paths.insert(
        "/firewall-rollouts/{rollout_id}/items".to_string(),
        json!({
            "get": {
                "summary": "List a firewall rules rollout's targets",
                "description": format!("At most 100 of the rollout's items in node_id order. Each is an object with node_id, phase (pending, in_flight, done or failed), attempts, last_error, issued ({{assignment_generation, issued_at}}, null until issued), next_check_at, lease_expires_at, updated_at, current_assignment ({{assignment_generation, revision_id}} the node has now, or null), assignment_changed_since_issue (true when a later assignment moved the node since this item issued one; null unless both are known), evidence, skip, node and blocker. evidence is the round of the node's latest accepted report, whatever assignment it answered: {{accepted_round, round_issued_at, age_seconds, within_report_window}}, or null when the node never reported. It shows the evidence's age, not proof: a round issued before the item's issued_at can't prove the item. age_seconds counts from when that round was first issued, on the database clock, rounded down; within_report_window is age under {} seconds, the store's report window, not the controller's proof bound. A done item stays done however old its evidence or if its node moved. skip is null, or {{reason, skipped_at, offline_since}} on a pending item the rollout skipped: reason is node_offline (skipped while rolling; offline_since is when its node went offline, when its status went stale or, with none, when it registered), node_unregistered or node_fenced (skipped at completion; offline_since null). node is the target's node now, in any phase: {{registered, fenced, online, offline_since}}, online as the controller judges it and offline_since set for a registered node that isn't online. A pending node_offline item past the skip cutoff with no skip means a guard held it, which the controller logs and reports in firewall_rules.rollout.offline_skip_held. blocker is null or a string naming what keeps an unfinished rollout's pending item from moving: skipped when the rollout skipped it, which the controller never leases again and completion counts as skipped; otherwise node_removed when its node is removed (its registration deleted, or its instance fenced for termination by a v2 drain), which the controller never leases and completion skips, so it holds neither a slot nor the rollout, except an issued canary, which keeps the rollout in canary until its node is no longer removed and the check proves it, or an operator aborts; otherwise node_offline when its node isn't online (unreachable, its status stale, or no status at all), which the controller doesn't lease, so an issued one is never checked, charged or failed and holds the rollout open until the node returns or is removed, or an operator aborts. A failed item has no blocker, even once its node is removed, and holds the rollout until an operator aborts it. Other values may be added. null doesn't mean the item will be leased next: a pause, the active limit, the failure hold, the canary pin, a node with a drain phase passed over as a new canary and the check's schedule aren't named. Use next_after as the after cursor; null means the last page.", REPORT_MAX_AGE.as_secs()),
                "parameters": [
                    rollout_id,
                    { "name": "phase", "in": "query", "schema": { "type": "string", "enum": ["pending", "in_flight", "done", "failed"] } },
                    { "name": "after", "in": "query", "schema": { "type": "string", "format": "uuid" }, "description": "A node_id: list the items after it" }
                ],
                "responses": {
                    "200": { "description": "Object with items and a nullable next_after cursor" },
                    "400": { "description": "Invalid rollout id or phase, or an invalid after or unknown query parameter (plain-text body)" },
                    "403": { "description": "Managing organization administrator required" },
                    "404": { "description": "No such rollout" }
                }
            }
        }),
    );
    paths.insert(
        "/firewall-rules/revisions/{revision_id}".to_string(),
        json!({
            "get": {
                "summary": "Get a stored firewall rules revision",
                "description": format!("Any stored revision, such as a rollout's to_revision_id. Object with revision_id, created_at and revision, which is {revision}, in canonical form."),
                "parameters": [{ "name": "revision_id", "in": "path", "required": true, "schema": { "type": "string", "format": "uuid" } }],
                "responses": {
                    "200": { "description": "The revision" },
                    "400": { "description": "Invalid revision id" },
                    "403": { "description": "Managing organization administrator required" },
                    "404": { "description": "No such revision" }
                }
            }
        }),
    );
    paths.insert(
        "/firewall-rollouts".to_string(),
        json!({
            "get": {
                "summary": "List firewall rules rollouts",
                "description": format!("At most 100 rollouts, newest first (ids are UUIDv7, so id order is creation order to the millisecond). Each is {rollout}. Use next_after as the after cursor; null means the last page. Find a rollout whose push reply was lost by its reason."),
                "parameters": [
                    { "name": "unfinished", "in": "query", "schema": { "type": "boolean", "default": false }, "description": "Only canary, rolling and paused rollouts" },
                    { "name": "after", "in": "query", "schema": { "type": "string", "format": "uuid" }, "description": "A rollout id: list the rollouts older than it" }
                ],
                "responses": {
                    "200": { "description": "Object with rollouts and a nullable next_after cursor" },
                    "400": { "description": "Invalid or unknown query parameter (plain-text body)" },
                    "403": { "description": "Managing organization administrator required" }
                }
            },
            "post": {
                "summary": "Start a firewall rules rollout",
                "description": "Saves the candidate and starts rolling it out if the adopted revision is still expected_adopted_revision_id and no rollout is unfinished. Starting adopts nothing and enforces nothing. Starts are refused unless SPACE_FIREWALL_RULES_ENROLLMENT_ENABLED is on, which targets every live Kubernetes worker, offline ones included. A lost response is an unknown outcome: read GET /firewall-rules before pushing again.",
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": {
                                "type": "object",
                                "additionalProperties": false,
                                "required": ["expected_adopted_revision_id", "reason", "revision"],
                                "properties": {
                                    "expected_adopted_revision_id": { "type": ["string", "null"], "format": "uuid", "description": "Required but nullable: the adopted_revision_id the candidate was reviewed against, or null when none was adopted. Omitting it is a 400." },
                                    "reason": { "type": "string", "minLength": 1, "maxLength": REASON_MAX_CHARS, "description": "Why, recorded on the rollout. No NUL." },
                                    "revision": { "type": "object", "description": format!("{revision}. Never a patch or a diff; duplicate keys and unknown fields are refused.") }
                                }
                            }
                        }
                    }
                },
                "responses": {
                    "201": { "description": "Object with revision_id, rollout_id, generation and review. review is {\"kind\":\"first_push\"} when nothing was adopted, or {\"kind\":\"against\"} with base_revision_id, changes (each {change: added, replaced or removed, rule_id}) and reordered, which is true when shared rules changed order even with no changes" },
                    "400": { "description": "Invalid body, precondition, reason or revision" },
                    "403": { "description": "Managing organization administrator required" },
                    "409": { "description": "The adopted revision isn't the expected one (adopted_revision_id, possibly null, is the current one; review again), a rollout is unfinished (rollout_id when known), another rollout took the slot first, starts aren't enabled, there is no live Kubernetes worker to target, or a target can't enforce the candidate" }
                }
            }
        }),
    );
    paths.insert(
        "/firewall-rollouts:rollback".to_string(),
        json!({
            "post": {
                "summary": "Roll back to a former firewall rules default",
                "description": "Starts a rollout of a former default, a revision a completed rollout adopted, exactly as a push starts one: the same precondition, unfinished-rollout check, targets and qualification, then canary, promotion, rolling and proof from every target before completion adopts it, except a pending one, issued or not, whose node is removed (its registration deleted, or its instance fenced for termination by a v2 drain), which completion skips. The rollout names the existing revision, so completion makes its original revision_id the default again. Without revision_id it targets the default from before the latest rollout: after an aborted push, the current default, which moves the push's nodes back; after a completed push or rollback, the default it replaced, so a second unnamed rollback undoes the first. Name revision_id in anything that may be retried; leave it out only interactively, reviewing the 201's revision_id. It never aborts an unfinished rollout. Rollbacks are refused unless SPACE_FIREWALL_RULES_ENROLLMENT_ENABLED is on, as pushes are. A lost response is an unknown outcome, and an aborted rollback isn't unfinished: read the newest of GET /firewall-rollouts, finished ones included; if one is yours by its reason, read its to_revision_id and phase. Retry only with revision_id named; an unnamed retry may pick another target.",
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": {
                                "type": "object",
                                "additionalProperties": false,
                                "required": ["expected_adopted_revision_id", "reason"],
                                "properties": {
                                    "expected_adopted_revision_id": { "type": ["string", "null"], "format": "uuid", "description": "Required but nullable: the adopted_revision_id the rollback was reviewed against. Omitting it is a 400." },
                                    "reason": { "type": "string", "minLength": 1, "maxLength": REASON_MAX_CHARS, "description": "Why, recorded on the rollout. No NUL." },
                                    "revision_id": { "type": ["string", "null"], "format": "uuid", "description": "The former default to roll back to; absent or null targets the default from before the latest rollout" }
                                }
                            }
                        }
                    }
                },
                "responses": {
                    "201": { "description": "As a push's: revision_id is the target's, and review is against the adopted revision (no changes when the target is the adopted revision)" },
                    "400": { "description": "Invalid body, precondition, reason or revision_id; a push body is refused for its revision field" },
                    "403": { "description": "Managing organization administrator required" },
                    "404": { "description": "No such revision" },
                    "409": { "description": "As a push's, or the named revision was never adopted, or with no revision_id nothing was adopted before the latest rollout" }
                }
            }
        }),
    );
    let actions = [
        (
            "pause",
            "Pause a firewall rules rollout",
            "Stops new work on a canary or rolling rollout: nothing is leased, issued or checked until resume, and a lease in flight can only be renewed, requeued, failed or redriven. The rollout keeps its slot.",
        ),
        (
            "resume",
            "Resume a paused firewall rules rollout",
            "Returns a paused rollout to rolling once it has issued more than one item, which only rolling does, and to canary otherwise. Never a promotion: a rollout paused right after promotion returns to canary, to be promoted again. Restarts the checks of issued items not yet done or failed.",
        ),
        (
            "promote",
            "Promote a firewall rules rollout past its canary",
            "Moves a canary to rolling once its one issued item is done and its node is still assigned the generation and revision that item issued. The check proved the canary when it wrote the item done; promotion doesn't judge that proof again, however old it is.",
        ),
        (
            "abort",
            "Abort a firewall rules rollout",
            "Ends a canary, rolling or paused rollout for good and frees its slot, so a new push can start. Each node still assigned the generation and revision one of the rollout's items issued is assigned the adopted revision at the next generation, and a FirewallRulesChanged wakeup is queued for each such worker in the same transaction; such a node's report about the rollout's revision is then refused. That moves what nodes are assigned, not what they enforce, and proves nothing: list the items and compare current_assignment with issued. A node a later assignment moved, or one the rollout never issued to, is left alone. With no adopted revision, which is the case until a rollout first completes, nothing is reassigned and nodes keep the rollout's revision until a later push. The adopted revision, the rollout's items and any pending round stay as they are. The controller no longer drives the rollout. A lease still live on it can no longer issue, check or renew, and keeps its node out of the next rollout until it is requeued, failed or lapses.",
        ),
    ];
    for (verb, summary, description) in actions {
        paths.insert(
            format!("/firewall-rollouts/{{rollout_id}}:{verb}"),
            json!({
                "post": {
                    "summary": summary,
                    "description": description,
                    "parameters": [
                        { "name": "rollout_id", "in": "path", "required": true, "schema": { "type": "string", "format": "uuid" } },
                        { "name": "If-Match", "in": "header", "required": true, "description": "The rollout generation the change was decided on, optionally quoted", "schema": { "type": "string", "pattern": super::IF_MATCH_GENERATION_PATTERN } }
                    ],
                    "requestBody": {
                        "required": true,
                        "content": {
                            "application/json": {
                                "schema": {
                                    "type": "object",
                                    "additionalProperties": false,
                                    "required": ["reason"],
                                    "properties": {
                                        "reason": { "type": "string", "minLength": 1, "maxLength": REASON_MAX_CHARS, "description": "Why, recorded in the audit log. No NUL." }
                                    }
                                }
                            }
                        }
                    },
                    "responses": {
                        "200": { "description": "Object with id, phase and generation, as the change left them" },
                        "400": { "description": "Invalid body, reason, If-Match or path" },
                        "403": { "description": "Managing organization administrator required" },
                        "404": { "description": "No such rollout, or an unknown action" },
                        "409": { "description": "The phase doesn't allow the change, or the canary can't be promoted. Object with error, refusal (finished, already_paused, not_resumable, not_canary, canary_not_done or superseded), and the rollout's current phase and generation. The phase refusals are checked before If-Match, so a retried change that already landed answers here; canary_not_done and superseded are checked after it" },
                        "412": { "description": "If-Match isn't the rollout's generation. Object with error, refusal stale, and the current phase and generation" },
                        "428": { "description": "If-Match is missing" }
                    }
                }
            }),
        );
    }
}
