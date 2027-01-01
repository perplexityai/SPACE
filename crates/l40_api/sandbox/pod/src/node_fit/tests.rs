use k8s_openapi::api::core::v1::{Affinity, NodeAffinity, NodeSelector, PodSpec};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;

use super::*;

fn node(name: &str, labels: &[(&str, &str)]) -> Node {
    Node {
        metadata: ObjectMeta {
            name: Some(name.to_string()),
            labels: Some(
                labels
                    .iter()
                    .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                    .collect(),
            ),
            ..ObjectMeta::default()
        },
        ..Node::default()
    }
}

fn requirement(key: &str, operator: &str, values: &[&str]) -> NodeSelectorRequirement {
    NodeSelectorRequirement {
        key: key.to_string(),
        operator: operator.to_string(),
        values: (!values.is_empty()).then(|| values.iter().map(|v| (*v).to_string()).collect()),
    }
}

fn term(
    expressions: Vec<NodeSelectorRequirement>,
    fields: Vec<NodeSelectorRequirement>,
) -> NodeSelectorTerm {
    NodeSelectorTerm {
        match_expressions: (!expressions.is_empty()).then_some(expressions),
        match_fields: (!fields.is_empty()).then_some(fields),
    }
}

fn spec(terms: Vec<NodeSelectorTerm>) -> PodSpec {
    PodSpec {
        affinity: Some(Affinity {
            node_affinity: Some(NodeAffinity {
                required_during_scheduling_ignored_during_execution: Some(NodeSelector {
                    node_selector_terms: terms,
                }),
                ..NodeAffinity::default()
            }),
            ..Affinity::default()
        }),
        ..PodSpec::default()
    }
}

#[test]
fn the_node_selector_needs_every_entry() {
    let pod = PodSpec {
        node_selector: Some(
            [
                ("role".to_string(), "sandbox".to_string()),
                ("pool".to_string(), "a".to_string()),
            ]
            .into(),
        ),
        ..PodSpec::default()
    };
    assert!(pod_node_affinity_admits(
        &pod,
        &node("a", &[("role", "sandbox"), ("pool", "a")])
    ));
    assert!(!pod_node_affinity_admits(
        &pod,
        &node("a", &[("role", "sandbox")])
    ));
    assert!(!pod_node_affinity_admits(
        &pod,
        &node("a", &[("role", "sandbox"), ("pool", "b")])
    ));
    assert!(!pod_node_affinity_admits(&pod, &node("a", &[])));
}

#[test]
fn label_expressions_and_within_a_term_and_terms_or() {
    let pod = spec(vec![
        term(
            vec![
                requirement("cohort", "In", &["green"]),
                requirement("blocked", "NotIn", &["true"]),
            ],
            vec![],
        ),
        term(vec![requirement("spare", "Exists", &[])], vec![]),
    ]);
    assert!(pod_node_affinity_admits(
        &pod,
        &node("a", &[("cohort", "green")])
    ));
    assert!(!pod_node_affinity_admits(
        &pod,
        &node("a", &[("cohort", "green"), ("blocked", "true")])
    ));
    assert!(!pod_node_affinity_admits(
        &pod,
        &node("a", &[("cohort", "blue")])
    ));
    assert!(pod_node_affinity_admits(&pod, &node("a", &[("spare", "")])));
}

#[test]
fn does_not_exist_gt_and_lt_compare_labels() {
    let pod = spec(vec![term(
        vec![
            requirement("drain", "DoesNotExist", &[]),
            requirement("slots", "Gt", &["2"]),
            requirement("slots", "Lt", &["9"]),
        ],
        vec![],
    )]);
    assert!(pod_node_affinity_admits(
        &pod,
        &node("a", &[("slots", "4")])
    ));
    assert!(!pod_node_affinity_admits(
        &pod,
        &node("a", &[("slots", "2")])
    ));
    assert!(!pod_node_affinity_admits(
        &pod,
        &node("a", &[("slots", "9")])
    ));
    assert!(!pod_node_affinity_admits(
        &pod,
        &node("a", &[("slots", "four")])
    ));
    assert!(!pod_node_affinity_admits(
        &pod,
        &node("a", &[("slots", "4"), ("drain", "")])
    ));
}

#[test]
fn match_fields_compare_the_node_name() {
    let pod = spec(vec![term(
        vec![requirement("cohort", "In", &["green"])],
        vec![requirement(NODE_NAME_MATCH_FIELD, "NotIn", &["old"])],
    )]);
    assert!(pod_node_affinity_admits(
        &pod,
        &node("new", &[("cohort", "green")])
    ));
    assert!(!pod_node_affinity_admits(
        &pod,
        &node("old", &[("cohort", "green")])
    ));
    let pinned = spec(vec![term(
        vec![],
        vec![requirement(NODE_NAME_MATCH_FIELD, "In", &["source"])],
    )]);
    assert!(pod_node_affinity_admits(&pinned, &node("source", &[])));
    assert!(!pod_node_affinity_admits(&pinned, &node("other", &[])));
}

#[test]
fn an_empty_term_matches_no_node() {
    assert!(!pod_node_affinity_admits(
        &spec(vec![term(vec![], vec![])]),
        &node("a", &[])
    ));
    assert!(!pod_node_affinity_admits(&spec(vec![]), &node("a", &[])));
}
