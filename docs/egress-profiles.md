# Operator egress profiles

[Documentation](../README.md)

Operators configure named, additive policies with `SPACE_EGRESS_PROFILES` on
API and cluster-controller processes at startup, including standby controllers.
Use the same configuration on both services. Unset or `{}` disables profiles.
For example:

```json
{
  "audit": {
    "default": true,
    "allow": [{"domain": "audit.example.test"}]
  },
  "sensor": {
    "allow": [{"domain": "sensor.example.test"}, {"cidr": "192.0.2.0/24"}],
    "tls_interception_exemptions": [{"domain": "sensor.example.test"}]
  }
}
```

Names contain 1–255 lowercase letters, digits, or hyphens. `default` defaults to false;
`tls_interception_exemptions` defaults to an empty list. Every profile needs a
declared `allow` list. To withdraw a contribution, keep its name and set
`"allow": []` with no TLS exemptions. It then contributes no destinations,
DNS allowances or exemptions. Removing the name blocks explicit resolution,
but live refresh drops the missing contribution from known projections and
keeps the selection so it can follow a restored definition. Both lists accept
IP, CIDR, and exact domain destinations.
Invalid JSON, duplicate or invalid names, unknown fields, and unsupported
selectors fail startup. Wildcard domain allows require explicit ports, and
two-label wildcards (`*.*.example.com`) fail startup unless
`SPACE_TWO_LABEL_WILDCARD_DOMAIN_ENABLED` is enabled.
TLS exemptions cannot use wildcards.

Authenticated federated native (`POST /v1/sandboxes`) and ECW (`POST /sandboxes`)
creates select profiles with `X-Space-Egress-Profiles: +sensor -audit`.
An absent header selects defaults only. Tokens are separated by single spaces;
empty, malformed, repeated, conflicting, and unknown tokens return HTTP 400.
A non-federated create ignores the header and applies no profiles, including
defaults, while recording an invalid-request admission.

Composition adds allows and exemptions without duplicates. Default-deny policies
also receive the ECW DNS resolver allowances. Explicit tenant denies and platform
denies still win; TLS exemptions do not themselves allow traffic.

The sandbox stores the selected names in `egress_profiles`, a PostgreSQL
text array. Selection is immutable for its lifetime; definitions are not stored.
Fresh creates, tenant policy replacement, and explicit template inheritance resolve
those names against the handling process's current configuration. A missing saved
name returns HTTP 503 without replacing the policy; queued creates retry within
the dispatcher's attempt and deadline limits.
Defaults apply only at admission, never when resolving a saved selection.

Native queued creates persist the names, including an explicit empty array, and
resolve definitions at execution. Nonempty selections participate in idempotency
matching; empty selections retain the pre-profile fingerprint.

Enable `SPACE_LIVE_NETWORK_POLICY` only after the
[writer rollout](../db/README.md#network-policy-source-rollout). With it off
(the default), creates and updates retain only the effective policy and forks
compose only requested additions onto that frozen policy. With it on, the
controller refreshes known bindings for its own substrate and a fork of a
known binding resolves the selected profiles against the original tenant
or template base. A source-generation race retries the fork. This periodic pass
does not guarantee withdrawal by a deadline or before a dormant sandbox wakes.
Verify the installed policy before relying on removal. For unresolved bindings,
replace the tenant policy or explicitly inherit the template default
(which discards tenant overrides). Replacement resolves current definitions only
against the supplied policy: supply a fresh, uncomposed tenant base. Resubmitting
the saved effective policy retains old profile allows as tenant allows. Keep
selected profiles configured while replacing or inheriting policies.

With `SPACE_FORK_EGRESS_PROFILE_ADDITIONS_ENABLED` on, a federated ECW fork
(`POST /sandboxes/{id}/fork`) may add profiles with
`X-Space-Egress-Profiles: +sensor`; off, the default, forks ignore the header.
The target selects the source's names plus the added ones. For a frozen
source, only the additions are composed onto its saved policy. Defaults are not
re-applied. A fork cannot remove a profile from the saved policy, so `-name`
returns HTTP 400, as do malformed, repeated, and unknown tokens and additions to
a non-federated source. A non-federated fork ignores the header. Added names
participate in fork idempotency matching; a fork without additions keeps its
previous fingerprint. Only a new fork checks added names against the
configuration, so an exact retry still replays its recorded outcome after an
added profile is removed.

`space.sandbox.egress_profile_admission{profile,outcome,reason}` reports `ok/ready`
for selected profiles and `failed/invalid_request` or `failed/unconfigured` for
invalid selections and missing saved definitions. Untrusted names at admission
use `profile:unknown`; missing saved definitions use the previously admitted name.
Alert on `failed/unconfigured` for configuration drift.

Upgrade database schemas and queued operation executors before API producers.
An executor from before fork additions completes a fork without the profiles it
added, so turn `SPACE_FORK_EGRESS_PROFILE_ADDITIONS_ENABLED` on only after every
cluster-controller runs a version that applies them. To roll back, turn it off
on every API replica and let admitted forks finish before downgrading executors.
While it is off, a retry of a fork that added profiles returns 409, because the
ignored header no longer matches the recorded request; keep it consistent across
API replicas.
Configure every API and cluster-controller replica before callers send selections
or rely on changed definitions. Different definitions may compose different
policies; a worker missing a selected name returns 503 and may exhaust retries.
All policy readers and running gateways must support TLS exemptions before
configuring nonempty exemption lists. Before downgrading, use compatible binaries
to remove exemptions from stored policies or retire the affected resources.
Disabling configuration does not remove saved policies. Before rolling back to
readers that reject empty lists, reconcile affected policies and replace empty
definitions with a configuration supported by the rollback target. Replace
port-bearing and wildcard entries before returning to a parser that accepts
only bare IP, CIDR and exact domains. Do not broaden a rule by stripping
its port restriction.
