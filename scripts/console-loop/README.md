# Console loop

A browser verification loop for the admin console (`ui/`) on the local Kind
stack. It seeds synthetic state through the public and admin APIs, signs in
through the real login page, visits every console route and runs the operator
flows, and records what happened at each step: a screenshot, console and page
errors, failed and slow requests, error toasts, and the step's own checks. Two
runs can be compared, for example `main` against a branch, and the comparison
fails when the branch has an error that `main` does not.

It produces development and review evidence, not a pass/fail gate: CI runs
its type check and unit tests but never the loop, and a clean comparison does
not certify a change. Smoke tests
against a Kind or deployed stack are typed `space_smoke` scenarios (see the
`space-validation` skill's smoke-testing reference); typed console scenarios
are a separate follow-up.

It acts only on one stack, on this host. `seed`, `clean`, and every `loop`
run that creates things:

- refuse an API or console URL that is not loopback (`localhost`,
  `127.0.0.0/8`, `::1`) unless `--allow-remote` is passed, and print the
  target they act on;
- read the stack's identity, the `id` and `created_at` of its cluster row
  (generated when its database is created; `managing_org_id` is the same on
  every stack), four ways: `/admin/api/v1/cluster` and `/auth/v1/cluster`,
  each signed in separately, through the API URL and through the console's
  origin, whose `/admin` and `/auth` proxies reach the backends its build
  names. They refuse when the readings differ, or differ from the identity
  the seed recorded. The tool's own API requests (the seeder's, `clean`'s
  and the steps' checks) and the requests it intercepts in the browser never
  follow a redirect; the console's own requests and navigations do.

A state recorded on a stack that is gone, for example after the Kind cluster
was recreated, is refused with the same message. If the stack the state was
recorded on no longer exists, delete `<out>/seed-<prefix>.json`; its objects
went with that stack. Otherwise point `--api-url` and `--base-url` at that
stack.

The check cannot prove more than that: the four readings came from one
database at that moment. It does not cover the console's other routes
(`/api`, the data plane's `/v1/sessions`) or requests the browser sends to
another origin, a proxy that routes differently later or per request, or two
stacks that share one database or a copy of it. `--allow-remote` drops only
the loopback check.

## Prerequisites

- The Kind stack, brought up with `infra/space/kind/scripts/up.sh`
  ([docs/installation.md](../../docs/installation.md)). The loop uses the
  console at `http://localhost:3000` (Tilt's port-forward), the API at
  `http://localhost:8080`, and the console account `up.sh` provisions
  (`root@local`, with the password from `SPACE_CONSOLE_PASSWORD`, default
  `password`).
- Node 22.12 or later, then, in this directory:

  ```bash
  npm ci
  npx playwright install --with-deps chromium   # once per host
  ```

- `ffmpeg`, only to turn captured videos into GIFs.

## Seed, run, clean

```bash
npm run seed                  # rerunnable; reuses what exists
npm run loop                  # every step, against http://localhost:3000
npm run loop -- --no-mutate   # skip the steps that create and delete things
npm run loop -- --only sandboxes,nodes --skip lifecycle
npm run clean                 # delete what the seed and loop created, except the seeded organizations
```

The seed creates, under a name prefix (`loop` by default), three tenant
organizations (one nested), six users across roles and organizations, two API
keys in the managing organization, and sandboxes that are running, paused,
suspended and stopped, one in a tenant organization, and one created and
deleted. Every name and organization display name carries the prefix, so
runs under two prefixes can share a stack. One `flows` step is the
exception: `sandboxes-search-hex-name` needs a name of hex digits and dashes,
which no prefix can start, so it names its sandbox `e2e-` and six random hex
digits, records it in the state, and deletes it again. Seeding sandboxes boots
Firecracker VMs and takes a minute or two; `--skip-sandboxes` leaves them out.

The state is `out/seed-<prefix>.json`: the stack it was seeded on, the
generated password of the seeded users, and every object the seed creates
and every object a `flows` step of the loop creates. `seed`, `loop` and
`clean` refuse a state that records another prefix than `--prefix`.

Each object is recorded as soon as the API answers its create; a sandbox
also with its create operation, since the answer names the sandbox while that
operation can still be queued, before the sandbox exists. A rerun reuses what
exists: it looks each organization, user and API key up by slug, email or key
name, and each sandbox by its recorded ID, then by its prefixed name. A
recorded sandbox that is not found yet while its create operation is still
unfinished is waited for (up to ten minutes) and never replaced by name. Seeding fails (exit 2) when it cannot discover or set up a fixture. It
ends by looking up every fixture the loop needs by ID: the organizations,
users and API keys and, unless `--skip-sandboxes` was given, each sandbox in
its resting state and the deleted one gone. The loop's `fixtures` step checks
the same set through the console.

The stack is disposable, and so is the state: the tool does not journal
creates or replay interrupted ones. If a rerun does not recover from an
interrupted `seed`, `loop` or `clean`, delete `out/seed-<prefix>.json` and run
`npm run seed` again, or recreate the stack. A create interrupted before the
API answered is not recorded, so `clean` does not delete what it made; a
reseed adopts a seeded fixture by its name, and recreating the stack removes
the rest.

`npm run clean` deletes what the state records:

- sandboxes, each by ID: it submits the delete, waits for its operation and
  for the sandbox to leave `deleting`, and counts one that is no longer
  found as gone. One not found while its create operation is unfinished is
  waited for first (up to ten minutes); if it still has not appeared, it stays
  recorded and counts as a failure. An absent sandbox is never deleted: the
  admin delete of an absent target records an operation in the caller's
  organization;
- users and API keys, by ID;
- the organizations loop runs created (`<prefix>-run-…`).

It keeps the seeded organizations (`<prefix>-acme`, `<prefix>-globex`,
`<prefix>-globex-research`), which the next seed reuses by slug, unless
`--delete-orgs` is given. Deleting an organization also deletes, by
`ON DELETE CASCADE`, its API keys, organization and user credentials,
credential references, master keys, storage vend identities, data-plane
revocation epochs, public operations and idempotency records, and template
build-base and publication grants. `clean` deletes organizations children
first, and refuses one that still holds a child organization, a user, an API
key or a sandbox that is not deleted, and reports it; it does not check the
rows that cascade. `clean` exits 1 when anything recorded was not deleted, and
keeps those objects in the state for the next run. It removes the state file
once nothing is left in it.

`--only` and `--skip` take comma-separated step names or tags, each matched
exactly; a name that is neither is an error. The tags are `routes`, `orgs`,
`users`, `api-keys`, `sandboxes`, `flows`, `lifecycle`, `templates`, `nodes`,
`drain-v2`, `roles`, `terminal`. Sign-in always runs. Steps tagged `flows` create objects
and delete them again; each records its object's ID as soon as the create is answered,
so if one fails before deleting, `npm run clean` removes it. They need a seed
state for the prefix, and the identity check above passes before any runs.
`--no-mutate` skips them. The `terminal` steps open a shell in the seeded
running sandbox and in the tenant organization's running sandbox, the second
through the admin terminal route, and type into it. They create no objects,
but they open terminal sessions, and the admin route records an admin audit
row for each of the second's, so `--no-mutate` skips them too. The steps are in [`src/steps.ts`](src/steps.ts).

A create in another organization needs an owner from its users. The `flows`
step `sandbox-create-other-org-owner` creates a sandbox in the seeded Acme
organization through the form: it checks that Create stays disabled until an
owner is chosen and that choosing another organization clears the owner,
picks Acme Developer (not Acme Admin, the organization's oldest user), checks
through the admin API that the sandbox's `user_id` is that user, and deletes
the sandbox again. `sandboxes-create-owner-states` answers the users reads
itself, as none for Acme and a 500 for Globex, and checks that the form says
so, keeps Create disabled and sends no create. It creates nothing, so
`--no-mutate` keeps it: every create POST the page sends while it runs is
recorded and aborted before it reaches the API, so a console that submits
without an owner shows up as a failed check, not as a sandbox.

`node-drain-section` reads the summary, opens the drain history and checks
the mode, start and last error with a synthetic active drain over the worker's
read.

Two `nodes` `flows` steps check v2 drain readiness without changing a node:
`node-drain-preview` runs Check v2 drain readiness on the node page of the
worker with the most sandboxes and checks the badge against the API's answer.
It expects a 200 and checks the panel's counts against its receipt, and that
the panel shows no "Could not check this node" box; for a 200 whose verdict is
`unknown`, evidence the API rejected, it checks that the panel's Reasons
table lists every reason, in order, reading each of its pages. It accepts only the refusals `ACCEPTED_PREVIEW_REFUSALS` in
[`src/nodes.ts`](src/nodes.ts) names (a recorded drain's 409, a worker too old
for a receipt's 501, and the 409 for a sandbox between lifecycle states, which
a freshly seeded stack can answer for about five minutes), each by its exact
status and reason. For a 409 with valid typed evidence showing only activity
or a need to recheck, the panel must show UNKNOWN and ask for a recheck
without a failure box. For every other non-200 with a response body, the
step checks the failure label. This display check does not change which
responses the step accepts.
`nodes-drain-preview-all` checks that Show gone nodes starts unchecked and
the readiness column is absent before a check. It applies the console's own
list rule to the API inventory. For the workers that rule keeps, Check all
listed workers must reach the expected count, preview no other workers and
show the correct badge on every page, with at most four checks in flight.
Both fail on any admin write the page sends while they run and check that each
worker keeps its drain phase. They create nothing, so `--no-mutate` keeps
them.

Two `nodes` steps are `flows` that drain a node: `node-forced-drain-undrain`
forced-drains a Kind worker through the node page and undrains it, and
`node-terminate-refused` drains one, shows a terminate refusal the step
answers itself (nothing is sent), then undrains the node while the terminate
confirmation is open so the API refuses the terminate it sends; a route guard
aborts that request unless the API reports the node undrained. Each drains
only a Kubernetes worker that holds no sandboxes or local snapshots, while no
node is in a drain phase and another worker exists, and records a failed check
instead when there is none. The Kind stack's drained-node terminator deletes
a drained node's Kubernetes Node unless it carries the
`space.pplx.net/drain-keep` annotation, so each step sets it with `kubectl`
through `--kube-context` (a `kind-*` context whose API server is on this host)
before draining, and removes it once the node is undrained. Before either,
each step cordons and uncordons the worker through the API and stops unless
the cordon shows up on that Node, which shows the context and the API are one
cluster. A step refuses a worker that already carries a
`space.pplx.net/drain-keep` annotation, whatever its value, and leaves it in
place; an interrupted run's own annotation (`console-loop-<run id>-<attempt>`) has to be
removed by hand. Runs against one stack aren't meant to overlap, and because
each run claims the annotation with its own run id through an annotate that
fails when the key exists, two runs can't drain the same worker. A step stopped
part-way can leave the node cordoned, drained or annotated. Undrain a drained
node with `space-admin-cli undrain-node <node id>`, which also uncordons it;
uncordon a node with no drain phase with Uncordon on its node page; and remove
the annotation with
`kubectl --context <context> annotate node <node> space.pplx.net/drain-keep-`,
where `<context>` is the run's `--kube-context` or `CONSOLE_LOOP_KUBE_CONTEXT`
(`kind-space-local` by default).

`node-gentle-drain-undrain` drains a worker the same way through the node
page's Drain, a v1 gentle drain: it checks that the request is
`{"mode":"gentle"}` with no engine and that the page shows a mode, no
engine and no Drain progress panel, then undrains it.

These three v1 drain steps (`node-forced-drain-undrain`,
`node-terminate-refused` and `node-gentle-drain-undrain`) need drain v2 off,
since the API refuses every v1 `:drain` while it is on. Kind's values turn it
on, so on a Kind bench each notes that and returns; run them against a stack
whose API and controller run with `SPACE_DRAIN_V2_ENABLED` `false`. A run
reads the switch once, from the cluster controller Deployment's literal
`SPACE_DRAIN_V2_ENABLED` through `--kube-context`.

The `drain-v2` steps run v2 drains (`:drain {engine: "v2", hold_seconds}`)
on a real Kind worker. The API serves them on Kind, but only the cluster
controller's v2 loop moves one along, and a v2 drain needs the node's EC2
instance recorded, so `nodes-v2-setup` does what `space_smoke`'s drain v2
scenarios do, with `kubectl` and `docker` through `--kube-context`: it takes
the smokes' controller and worker-cordon Leases, checks that the bench's
values turn `SPACE_DRAIN_V2_ENABLED` on for the controller, records its
standing `SPACE_NODE_DRAIN_TERMINATOR_KIND` and its replicas in
`out/drain-v2-standing.json`, turns the `aws` terminator on (against Kind's
fake EC2; Kind's v1 drains run `kube-delete`) and waits for the rollout, and
re-registers each worker that holds no sandbox under a fake AWS providerID,
waiting until the node's preview no longer names its instance unrecorded.
`nodes-v2-teardown` puts the recorded config back and releases the Leases;
the workers keep their fake instances. A setup that fails part way puts the
recorded config back too, before it releases the Leases; if that fails, the
file keeps it. Both carry every v2 flow's name as a
tag, so `--only node-drain-progress` runs them around it. A run interrupted
in between leaves the file, which the next setup restores from, and Leases
held by a loop process that is gone, which the next run on this host takes
over.

The v2 flows drain only such a worker, while no node is in any drain, under
the drain-keep override, and undrain it in `finally`, waiting until the v2
drain, its cancel included, is gone. A worker that a seeded sandbox runs on
is never re-registered or v2-drained, so seed with one worker cordoned (for
example `:cordon` it through the admin API before `npm run seed` and
`:uncordon` it after) to keep it free. They read the node through the
loop's own API client, outside the page, so that the node answers the page
receives are the console's own:

- `node-v2-drain-now` starts a v2 drain with the hold Now (`hold_seconds:
  0`), follows the empty worker to `drained`, checks that neither the
  draining nor the drained node offers Upload local snapshots, shows the API's own phase
  refusal for a terminate sent after an undrain (`:terminate` refuses a v2
  node only on its phase), and waits for the undrain's cancel to finish;
- `node-v2-hold-shorten-undrain` places one running sandbox on the worker,
  starts with a custom hold of 600 s, waits for the controller to store the
  node's report under the drain's generation (the API doesn't show the seal),
  checks the panel and the nodes-list cell, shows the API's 409
  `drain_v2_in_progress` for a preview of the drained node, shows that
  Shorten hold refuses a longer
  hold before sending it, shortens the hold to 300 s and follows the deadline
  there, gets the API's 409 for a shorten a stale page sends
  after another client shortened the drain, the API's 400 for `mode` beside
  `engine: v2` (the step adds it to the request), a 503 and a network error
  (answered by the step), and the page's stale-read warning, then, with the
  cluster controller scaled to 0 so nothing moves, End hold now (`hold_seconds:
  0`) and an undrain mid-drain, whose cancel stays pending until the
  controller is scaled back, while the page offers no drain and no Upload
  local snapshots;
- `node-v2-refusals` shows the cap's 409 with `Retry-After`, the stale
  heartbeat's 409 and the switched-off 400, each answered by the step with
  the API's body;
- `node-v2-states` renders states the stack can't be put in on demand from
  the node's own answer with its drain fields changed: terminating with the
  instance fenced, a v2 drain whose progress the API left out, an unknown
  phase and engine, a malformed and an unrecognized report, a node the
  controller's fresh terminate check returned to `drained` with why in
  `drain_last_error`, the nodes list with a malformed one, and a node the
  drain let go (404);
- `node-drain-progress` places two running sandboxes and a paused one on
  the worker (a v2 drain refuses a node that holds a stopped sandbox),
  drains it with a hold of 150 s, and at each stage (held until the
  deadline, the paused one evacuated at once, past the
  deadline, every one evacuated, `drained`) checks the Drain progress panel
  against the answer the page rendered it from (its headline, the counts
  from `evacuated_total` and the report, each pending row's wait, `running`
  and warm-pool label, each evacuated row) and each sandbox's own row
  against that answer, and at `drained` that every resident is counted,
  a released one through `evacuated_total`; a warm-pool member, stalled
  (past the deadline, 15 minutes after `evacuated_grew_at`) and cancelling
  are that answer with the fields that make each set by the step. It writes
  every report it read to
  `node-drain-progress-timeline.json` in the run directory and deletes the
  sandboxes at the end.

A step that answers the page itself notes `SYNTHETIC:` and what it answered.

Two read-only `nodes` steps cover what holds a node. Both pick the worker
the admin API's `GET /v1/nodes/{id}/holds` reports the most holds for, a node
in a drain phase first. `node-holds-panel` checks that the node page's "What
holds this node" panel groups the holds answer the page received in the five
groups in order, under the residency evidence the answer reports. It checks
that only Needs you starts open, expands each kind and compares its gate
summary to the holds answer. It reads every page, checking each sandbox's
link, reason and exact gates. It checks the sentence directly under Needs
you and opens Why elsewhere, or checks for one notice under a v2 drain.
Filtering by a public sandbox ID must open just its reason, with one match
and a filtered count. Clearing restores the headings and mounted row count.
The step then repeats the visit with a synthetic v2 node read and the real
holds, checking for one notice and no row sentences in an opened reason.
It also checks that Upload local snapshots
sits beside the local-only rows exactly when the API accepts that action, under a v1 drain, and
that a node no term counts reads "Nothing holds this node" in the panel and
the node summary. `node-history-filters` opens the collapsed History and
checks the lifecycle filter and, on a draining node, "Failed during this
drain" against the requests the page sends, and that after the Reload and the
toggle the History shows the answer's sandboxes in its order, newest change
first. The loop seeds no holds: on a stack where nothing holds a node, the
panel step notes that and checks only the empty panel.

Each run writes `out/runs/<time>[-<label>]/`:

- `summary.json`: per step, its URL, screenshot, duration, events (each with a
  `signature`) and notes, including the checks that passed;
- `summary.md`: the same, to read;
- one full-page PNG per step.

`out/runs/latest` links to the newest run. `out/` is git-ignored.

Every setting is a flag or an environment variable:

| Flag | Variable | Default |
|---|---|---|
| `--base-url` | `CONSOLE_LOOP_BASE_URL` | `http://localhost:3000` |
| `--api-url` | `CONSOLE_LOOP_API_URL` | `http://localhost:8080` |
| `--email` | `CONSOLE_LOOP_EMAIL` | `root@local` |
| `--password` | `CONSOLE_LOOP_PASSWORD`, then `SPACE_CONSOLE_PASSWORD` | `password` |
| `--out` | `CONSOLE_LOOP_OUT` | `./out` |
| `--prefix` | `CONSOLE_LOOP_PREFIX` | `loop` |
| `--template` (seed) | `CONSOLE_LOOP_TEMPLATE` | `seed:latest` |
| `--kube-context` | `CONSOLE_LOOP_KUBE_CONTEXT` | `kind-space-local` |

`SPACE_UI_DATADOG_LOGS_URL` has no flag: set it in the loop's environment to
what the console under test has, and the detail step then requires the
"Datadog logs" link (only whether it is set is read, not its value).

A prefix is up to 32 lowercase letters, digits and dashes. `npm run seed`
also takes `--skip-sandboxes`, and `npm run clean` takes `--delete-orgs`.
`npm run loop` also takes `--label NAME`, `--slow-ms N` (default 1500),
`--compare RUN`, `--headed`, `--loopback-hosts` (see below), and `--video`, which records the run as
`run.webm` in its run directory and each step's place in it (`video` in
`summary.json`). `npm run gifs -- <run> [--steps NAMES] [--width N] [--fps N]
[--max-seconds N]` cuts that recording into one GIF per step,
`<run>/gifs/<NNN>-<step>.gif`, with `ffmpeg`; a step longer than
`--max-seconds` (40) plays faster so its GIF lasts that long, and
`gifs/cuts.json` says by how much. Run `npm run typecheck` and `npm test` (unit
tests that need no stack) after changing the scripts; the SPACE Guide job of
Pull CI runs both. The tool lives under `scripts/`, outside the paths that
select the Kind smoke (`ci/kind-pull-paths.txt`) and outside `ui/`'s build.

## The fast loop: `next dev`

For quick iteration, run the console from your checkout with hot reload,
against the stack's port-forwarded backends. Tilt already serves on port
3000, so use another port:

```bash
cd ui
npm ci
NEXT_PUBLIC_API_URL=http://localhost:8080 npx next dev --port 3001
```

In development the data plane defaults to `http://localhost:8090`
(`ui/next.config.js`); `NEXT_PUBLIC_ADMIN_API_URL` and
`NEXT_PUBLIC_DATA_PLANE_URL` override the admin and data-plane backends (see
[ui/README.md](../../ui/README.md)). An edit shows within a second. Point
the loop at it:

```bash
npm run loop -- --base-url http://localhost:3001 --only users
```

A development build adds warnings that a production build does not print.
React 19 logs its development warnings with `console.error`, as format
strings whose `%s` placeholders reach the console unformatted, and antd logs
"Warning: …" messages. The loop records console errors of those two shapes
as `devwarn` events, which never fail a comparison; any other console error,
including a development-only one without placeholders, is a `console`
event.

## The real loop: the Tilt image

Tilt rebuilds the `space-ui` image whenever `ui/` changes in the checkout it
runs from, and rolls it out behind `http://localhost:3000`; that takes about
a minute. This is the production build the stack ships, and the one to show
in review. `NEXT_PUBLIC_*` values are fixed when the image is built (the
`Tiltfile` passes the in-cluster API and data-plane addresses), so setting
them at runtime has no effect.

## Comparing a branch with `main`

Run the loop once on `main` and once on the branch, against the same seeded
stack, then compare:

```bash
git switch main          # Tilt rebuilds space-ui; wait for it to roll out
npm run loop -- --label main
git switch my-branch     # and wait again
npm run loop -- --label branch --compare out/runs/<time>-main
```

`--compare` (or `npm run compare -- <before-run> <after-run>` for two existing
runs) compares error types, with IDs, counts and seeded names replaced by
placeholders. For a failed request, a console or page error, the type leaves
out the step, so a known error that shows up on another page is not new. A
failed check or an exception keeps its step: the same check failing in a
new step is new. The comparison lists the types the later run has and the
earlier one does not, the ones it resolved, and the ones the later run did
not cover (it did not run every step they appeared in, for example with
`--only` or `--no-mutate`), and exits 1 when there are new ones. `slow` and
`devwarn` events are reported but never fail a comparison.

Each event belongs to the step that issued its request. A response that
arrives after that step has ended, including a body that finishes reading
after it, is listed in the current step's notes as "late", not counted
against it; a step's evidence is fixed once its result is taken.

To compare without switching the Tilt checkout, serve `main` with a production
build on another port and pass `--base-url` to each run. The backend addresses
are fixed at build time, so set them for the build:

```bash
# in the ui/ directory of a main worktree
npm ci
NEXT_PUBLIC_API_URL=http://localhost:8080 NEXT_PUBLIC_DATA_PLANE_URL=http://localhost:8090 npx next build
npx next start --port 3002
```

## Using runs as evidence

An agent or reviewer checks a change with the runs, not by guessing at the UI:

- Before changing a page, run the steps that cover it on the base branch.
  Afterwards, run them again with `--compare` on the earlier run. Treat a new
  error type as a regression to fix, not as noise.
- Read `summary.md` for each step's events, and open the step's screenshot to
  see the page. An event's `body` holds the response body of a failed request.
- A passing check is listed as `ok: …` under the step's notes; a failing one is
  a `check` event.
- To test an error path, a step can answer a request itself with
  `page.route(…, (route) => route.fulfill(…))`. Set the `x-console-loop-synthetic`
  header on such a response; the recorder does not report responses that
  carry it.
- Put a behavior check that does not need a browser in a typed `space_smoke`
  scenario, per the `space-validation` skill's smoke-testing reference, not in
  the loop. Add a step to `src/steps.ts` only for what a browser alone can
  show: how a page renders, navigation, dialogs, and console errors.
- The runs are development and review evidence, not a pass/fail gate: a step
  that passes does not certify a change, and the loop is not a regression
  suite.

## Capturing media for a pull request

```bash
npm run capture -- --name nodes-page --route /dashboard/nodes --route /dashboard/sandboxes --scroll
```

This signs in, records the routes at 1280×800, and writes
`out/media/nodes-page.webm`, plus `nodes-page.gif` when `ffmpeg` is installed.
Step screenshots from a run are in its run directory. Attach media to the pull
request instead of committing it.

`--loopback-hosts`, on `npm run loop` and `npm run capture`, rewrites each
IPv4 literal outside `127.0.0.0/8` in the JSON responses it intercepts (the
page's `/admin/` and `/api/` requests) to `127.0.0.<last octet>` before the
page sees it, a Kind node's address included. That is all it rewrites:
hostnames, IPv6 addresses, any other response, event streams and anything
the page renders from elsewhere reach screenshots and videos as they are,
so check the media before you share it. A step's checks that read the API
through the page see the same rewritten answers. The tool's own requests
outside the browser (the seed, `clean` and the stack identity check) are not
rewritten.

`--click LABEL` clicks the button LABEL names on each route that has one and
records what it shows, for an action whose result is the point, such as
`--click 'Check v2 drain readiness'` on a node page. LABEL is the button's visible
text, or its whole accessible name, which an icon's label leads ("eye Check
v2 drain readiness"); either must match exactly, so a label never picks a longer button.
A LABEL that more than one button on a page matches stops the capture with
the buttons it matched.

A new API key's secret is shown once, in a dialog. The API-key step sends
every POST through `page.route`: it fetches the answer without following a
redirect (a 3xx is refused), records the key's ID from a create's answer (a
POST whose path ends in `/api-keys`), and hands the page the answer with
every `secret` replaced, so the browser never holds a live key, and the
dialog in its screenshots and video shows the placeholder
`console-loop-placeholder-not-a-key`. It fails closed: if a JSON answer with
a `secret` reaches the page some other way, the dialog opens before the
route answered the create, or the dialog shows anything shaped like a key,
the step opens `about:blank` before any screenshot and fails, and the run
stops: no later step runs, the browser is closed, and with `--video` the
run's recording is deleted on the way out, which the run's output and
summary say; the run exits 1. A run interrupted while it closes the browser
or deletes the recording (or killed at any point) can still leave a raw
recording under its run directory's `.video/`: delete that directory before
you share a run. The recorder replaces anything shaped like a key (64 hex characters) in
what it writes with `<redacted>`. `npm run capture` only visits routes and creates
no keys.

The fixtures are synthetic, but screenshots and videos show everything the
console account can see on the stack: other organizations, users, sandboxes,
nodes and templates, whoever created them. Run the loop on a disposable
stack that holds nothing else, and look at each image before you share
it.
