# Full network policies through ECW

[Documentation](../README.md)

ECW create requests can carry a complete native `NetworkPolicyV1` JSON document
in the string metadata field `network.policy`. This bridge lets SDK callers
construct one policy for ECW and native create without server-side feature
configuration. Native clients send the same document as `network_policy`.

```json
{
  "metadata": {
    "network.policy": "{\"version\":\"v1\",\"egress\":{\"default_action\":\"allow\",\"allow\":[],\"deny\":[]},\"tls_interception\":\"on\",\"tls_interception_exemptions\":[{\"domain\":\"sensor.example.com\"}]}"
  }
}
```

This is a complete replacement for the template policy, not an overlay. Include
all intended allow/deny rules, TLS settings, credential rules, and DNS resolver
permissions. ECW does not add its implicit DNS permissions to a full policy.
Explicit and platform denies retain their usual precedence. Existing server
policy additions, including deployment-wide TLS exemptions, still apply.

A `wildcard_domain` of `*.example.com` matches names one or more labels below
`example.com`; `*.*.example.com` matches only names two or more labels below
it. Neither matches the apex, and no other `*` placement is accepted. Like
other domain egress rules, wildcard matching applies to DNS queries and
DNS-attributed TCP egress; UDP via DNS attribution remains refused. TLS
interception exemptions accept only the `*.example.com` form. Policy intake
rejects `*.*.` until `SPACE_TWO_LABEL_WILDCARD_DOMAIN_ENABLED` is enabled on
`space-api` and `space-cluster-controller`; policy readers accept it
unconditionally. Readers that predate `*.*.` reject a policy that uses it, so
upgrade every policy reader before enabling the flag.

Do not combine `network.policy` with `network`, `allow_internet_access`
(`allowInternetAccess`), or `network.tls_interception`: ECW returns HTTP 400
rather than choosing precedence. SDK callers must omit these fields entirely,
including automatically populated defaults. Malformed policies also return 400.
The bridge consumes `network.policy`; it is not duplicated in sandbox metadata.
Other metadata and create settings retain their existing behavior.

Deploy bridge-capable APIs before enabling callers. Older APIs treat this key
as ordinary metadata and do not enforce its policy. Requests without the key
retain the existing E2B translation and legacy opt-in behavior. Callers can later
switch to native create without changing their policy construction.

Credential rules explicitly list the HTTP methods that receive injected headers:
`GET`, `POST`, and `HEAD` are supported. A GET grant does not include HEAD. Deploy
HEAD-capable API and policy consumers, including gateways, before enabling rules
that list HEAD; older consumers reject the new method. Existing GET/POST rules
retain their behavior. Remove HEAD from policies before rolling consumers back to
a version that cannot read it.

## Adding policy fields

On a cold create, the containerd shim converts the pod's network-policy
annotation for sandbox-manager and rejects any field it does not recognize, at
any level, instead of dropping it. Restores keep sandbox-manager's stored policy
and do not read the annotation. Serialize a new field only when it is used, so
policies without it stay readable by every shim. Roll a shim that accepts the
field out to every sandbox node before any API sets it. On a node whose shim
predates the field, those cold creates fail with `InvalidArgument` and count in
`space.shim.operation.error` with `step:parse_network_policy`. Keep the field in
the shim while any pod annotated with it remains.
