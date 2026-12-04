# `pplx-space-sandbox-lifecycle`

`src/substrate.rs` is the `Substrate` wrapper over the Direct and Kubernetes
adapters. The substrate contract in
`crates/l40_api/api/src/controllers/substrate/AGENTS.md` applies to every
change to it and to `src/substrate/`; read it first.

`src/controller/` is the lifecycle controller, shared code that calls the
adapters through the wrapper; the same contract's rules for shared code apply
to it.
