//! Whether a rendered sandbox Pod's node selector and required node affinity
//! admit a Node.
//!
//! [`pod_node_affinity_admits`] reads the constraints from the Pod spec
//! itself, the one [`build_sandbox_pod`] rendered, rather than from the inputs
//! that rendered it, so a term the renderer adds is evaluated without a second
//! list to keep in step. Admission can only narrow these constraints, so a
//! Node they refuse can't run the Pod. Taints aren't evaluated, because the
//! API server can add tolerations the rendered Pod doesn't carry. Resources,
//! ports, volumes and Pod affinity aren't evaluated either.
//!
//! [`build_sandbox_pod`]: super::build_sandbox_pod

use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::{Node, NodeSelectorRequirement, NodeSelectorTerm, PodSpec};

use super::NODE_NAME_MATCH_FIELD;

/// Whether `node` satisfies `spec`'s `nodeSelector` and its required node
/// affinity: every selector entry, and at least one required term, whose
/// label expressions and `metadata.name` fields all hold. kubelet admits a
/// Pod bound by `spec.nodeName` on these alone.
pub fn pod_node_affinity_admits(spec: &PodSpec, node: &Node) -> bool {
    let empty = BTreeMap::new();
    let labels = node.metadata.labels.as_ref().unwrap_or(&empty);
    let node_name = node.metadata.name.as_deref().unwrap_or_default();
    let selector_holds = spec.node_selector.as_ref().is_none_or(|selector| {
        selector
            .iter()
            .all(|(key, value)| labels.get(key) == Some(value))
    });
    let required = spec
        .affinity
        .as_ref()
        .and_then(|affinity| affinity.node_affinity.as_ref())
        .and_then(|node_affinity| {
            node_affinity
                .required_during_scheduling_ignored_during_execution
                .as_ref()
        });
    let affinity_holds = required.is_none_or(|required| {
        required
            .node_selector_terms
            .iter()
            .any(|term| term_matches(term, labels, node_name))
    });
    selector_holds && affinity_holds
}

/// A term with no requirements matches no Node, as in kube-scheduler.
fn term_matches(term: &NodeSelectorTerm, labels: &BTreeMap<String, String>, name: &str) -> bool {
    let expressions = term.match_expressions.as_deref().unwrap_or_default();
    let fields = term.match_fields.as_deref().unwrap_or_default();
    if expressions.is_empty() && fields.is_empty() {
        return false;
    }
    expressions
        .iter()
        .all(|requirement| label_requirement_holds(requirement, labels))
        && fields
            .iter()
            .all(|requirement| field_requirement_holds(requirement, name))
}

fn label_requirement_holds(
    requirement: &NodeSelectorRequirement,
    labels: &BTreeMap<String, String>,
) -> bool {
    let value = labels.get(&requirement.key);
    let values = requirement.values.as_deref().unwrap_or_default();
    match requirement.operator.as_str() {
        "In" => value.is_some_and(|value| values.contains(value)),
        "NotIn" => value.is_none_or(|value| !values.contains(value)),
        "Exists" => value.is_some(),
        "DoesNotExist" => value.is_none(),
        "Gt" | "Lt" => {
            let (Some(value), [bound]) = (value, values) else {
                return false;
            };
            let (Ok(value), Ok(bound)) = (value.parse::<i64>(), bound.parse::<i64>()) else {
                return false;
            };
            if requirement.operator == "Gt" {
                value > bound
            } else {
                value < bound
            }
        }
        _ => false,
    }
}

/// Kubernetes accepts only `metadata.name` with `In` or `NotIn` here.
fn field_requirement_holds(requirement: &NodeSelectorRequirement, name: &str) -> bool {
    if requirement.key != NODE_NAME_MATCH_FIELD {
        return false;
    }
    let values = requirement.values.as_deref().unwrap_or_default();
    let listed = values.iter().any(|value| value == name);
    match requirement.operator.as_str() {
        "In" => listed,
        "NotIn" => !listed,
        _ => false,
    }
}

#[cfg(test)]
mod tests;
