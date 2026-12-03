//! No test-only feature on a normal or build dependency.
//!
//! Most release image builds run from the workspace root without `-p`,
//! which selects every member, and Cargo unifies a package's features
//! across the members a build selects: a test-only feature, such as
//! `test-support`, that one member enables on a normal dependency of
//! another workspace crate is built into every binary those builds link
//! with that crate, and one enabled on a build dependency into the copy of
//! that crate that build scripts use. A feature is test-only when its name
//! starts with `test-`. `normal_edges` reports each such edge, in any
//! `[target.<target>.…]` table too. A `[dev-dependencies]` edge, which only
//! tests, examples and benchmarks build with, may enable one. The rule reads
//! the edges `cargo metadata` reports, so a feature an edge inherits from its
//! `[workspace.dependencies]` entry counts as the edge's own.

use crate::{
    config::Mode,
    context::{Context, Crate, Dependency},
    finding::{Finding, Location},
    rules::Rule,
};

pub struct TestFeatures;

impl TestFeatures {
    /// The rule's name, as in its finding codes.
    pub const NAME: &'static str = "test_features";
}

const RULE: &str = TestFeatures::NAME;
const NORMAL_EDGES: &str = "normal_edges";

impl Rule for TestFeatures {
    fn check(&self, ctx: &Context) -> Vec<Finding> {
        let Some(config) = &ctx.config.rules.test_features else {
            return Vec::new();
        };
        let mut findings = Vec::new();
        for krate in &ctx.crates {
            for dependency in &krate.dependencies {
                if dependency.is_dev() || !is_member(ctx, &dependency.package) {
                    continue;
                }
                let enabled: Vec<&str> = dependency
                    .features
                    .iter()
                    .map(String::as_str)
                    .filter(|feature| feature.starts_with("test-"))
                    .collect();
                if !enabled.is_empty() {
                    findings.push(finding(
                        config.normal_edges.mode,
                        krate,
                        dependency,
                        &enabled,
                    ));
                }
            }
        }
        findings
    }
}

fn is_member(ctx: &Context, package: &str) -> bool {
    ctx.crates.iter().any(|krate| krate.name == package)
}

/// The finding for `dependency` of `krate`, which enables the test-only
/// features `enabled`, shown on the manifest line that declares it.
fn finding(mode: Mode, krate: &Crate, dependency: &Dependency, enabled: &[&str]) -> Finding {
    let manifest = krate.manifest();
    let to = &dependency.package;
    let features = match enabled {
        [feature] => format!("the test-only feature {feature}"),
        _ => format!("the test-only features {}", enabled.join(", ")),
    };
    let reaches = match dependency.kind.as_deref() {
        Some("build") => format!("the copy of {to} that build scripts use"),
        _ => format!("every binary that links {to}"),
    };
    let detail = format!(
        ": {} enables {features} of {to}, a workspace crate, on {}, but only [dev-dependencies] \
         may enable a test-only feature: a build from the workspace root, as the release images \
         run, can build it into {reaches}. Remove it from this entry, or from the \
         [workspace.dependencies] entry this one inherits it from, and enable it on a \
         [dev-dependencies] entry for {to}. If this crate's own test-only code needs it, gate that \
         code behind a feature of this crate that forwards it, as the archcheck README's Test \
         features section shows; if production code needs what it gates, take that code out from \
         behind the feature.",
        krate.name,
        dependency.describe(),
    );
    Finding {
        rule: RULE,
        instance: None,
        behaviour: NORMAL_EDGES,
        path: manifest.clone(),
        detail,
        mode,
        location: Location {
            path: manifest,
            line: dependency.line,
        },
    }
}
