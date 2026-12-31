# pplx-space-must-finish

A future runs only while it is awaited. A timeout, a `select!` or an early
return drops it partway, and then only `Drop` runs. A call that owns something
outside the process must then either end it safely or fail loudly.

```rust,ignore
struct ReleaseLease(Lease);

impl Policy for ReleaseLease {
    fn dropped_unfinished(&mut self) { /* ... */ }
}

pub fn renew(self) -> Guarded<impl Future<Output = ()>, ReleaseLease> {
    Guarded::new(ReleaseLease(self.lease()), async move { /* ... */ })
}
```

The guard is in the returned future, so it holds from before the first poll. A
guard made inside an `async fn` does not exist before that, and a guard in
`self` can be let go partway through a call.

`Policy` has no default. End the process only where the process owns the thing.

`cargo arch`'s `must_finish` rule asks this of every workspace crate's calls,
and one `drop_sweep!` test per policy. The
sweep (feature `test-support`) drops the call before its first poll, after each
pending poll and after it was ready, each in a process of its own. A sweep
states the exit code it expects, one for every point or one per point, so that a
policy can be a safe end at some points and fatal at others.
