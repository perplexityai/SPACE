use super::*;
use pplx_space_sbx_mgr_client::auto_lifecycle::whole_seconds_to_proto;
use pplx_space_sbx_mgr_client::proto as sbx_proto;
use pplx_space_template_mgr_client::proto::TemplateFullInfo;

fn template(
    name: &str,
    default_auto_lifecycle: Option<sbx_proto::AutoLifecyclePolicy>,
) -> TemplateFullInfo {
    TemplateFullInfo {
        name: name.to_string(),
        default_auto_lifecycle,
        ..Default::default()
    }
}

fn stage(
    at_seconds: u64,
    action: sbx_proto::AutoLifecycleIdleAction,
) -> sbx_proto::AutoLifecycleStage {
    sbx_proto::AutoLifecycleStage {
        condition_set: sbx_proto::AutoLifecycleConditionSetId::AccessIdle as i32,
        at: Some(whole_seconds_to_proto(at_seconds)),
        action: action as i32,
    }
}

#[test]
fn list_row_shows_the_default_auto_lifecycle_policy_before_base_snap() {
    let suspend_then_delete_on_access_idle = sbx_proto::AutoLifecyclePolicy {
        wake: Some(sbx_proto::AutoLifecycleWakePolicy {
            on: vec![sbx_proto::AutoLifecycleWakeSource::Access as i32],
        }),
        condition_sets: vec![sbx_proto::AutoLifecycleConditionSet {
            id: sbx_proto::AutoLifecycleConditionSetId::AccessIdle as i32,
            kind: sbx_proto::AutoLifecycleConditionKind::Inactivity as i32,
            activity_source: Some(sbx_proto::AutoLifecycleActivitySource::Access as i32),
            max_guest_idle_extension: None,
        }],
        stages: vec![
            stage(600, sbx_proto::AutoLifecycleIdleAction::Suspend),
            stage(86_400, sbx_proto::AutoLifecycleIdleAction::Delete),
        ],
    };
    // An unspecified wake source is a value the proto conversion refuses.
    let unconvertible = sbx_proto::AutoLifecyclePolicy {
        wake: Some(sbx_proto::AutoLifecycleWakePolicy {
            on: vec![sbx_proto::AutoLifecycleWakeSource::Unspecified as i32],
        }),
        ..Default::default()
    };

    let cases = [
        (
            template("with-policy", Some(suspend_then_delete_on_access_idle)),
            "wake:access | idle:suspend@10m,delete@1d | break:access",
        ),
        (template("no-policy", None), "-"),
        (template("unconvertible", Some(unconvertible)), "<invalid>"),
    ];
    for (template, auto) in cases {
        let name = template.name.clone();
        assert_eq!(
            list_row(template),
            vec![
                name.as_str(),
                "-",
                "-",
                "-",
                "-",
                "-",
                auto,
                "off 2c/1024MiB",
                "-",
            ],
            "{name}"
        );
    }
}
