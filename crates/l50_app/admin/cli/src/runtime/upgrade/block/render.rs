use super::{BlockReport, append_titled_list, describe_legacy, new_condensed_table, opt_env};

pub(super) fn render_block_report(report: &BlockReport) -> String {
    let heading = match (report.dry_run, report.contained) {
        (true, true) => "Runtime upgrade 0-day block (dry run): READY",
        (true, false) => "Runtime upgrade 0-day block (dry run): BLOCKED BY GATES",
        (false, true) => "Runtime upgrade 0-day block: CONTAINED",
        (false, false) => "Runtime upgrade 0-day block: INCOMPLETE",
    };
    let policy_line = match report.policy_generation {
        Some(g) => format!(
            "Policy generation: {g} (default: {}, legacy unbound: {})",
            opt_env(report.default_environment_ref),
            describe_legacy(report.legacy_unbound_allowed),
        ),
        None => format!(
            "Policy: unavailable (post-block scan failed; expected generation: {})",
            report.nodes.expected_generation,
        ),
    };
    let n = &report.nodes;
    let nudged = if report.reconcile_nudged {
        ", reconcile nudged"
    } else {
        ""
    };
    let mut out = format!(
        "{heading}\nCluster: {} ({})\n{policy_line}\n",
        report.cluster_name, report.cluster_id,
    );
    if let Some(sc) = &report.state_capture {
        let action = match (report.dry_run, sc.captured_baseline) {
            (true, true) => "would capture baseline policy",
            (true, false) => "existing baseline policy preserved",
            (false, true) => "captured baseline policy",
            (false, false) => "kept existing baseline policy",
        };
        out.push_str(&format!("Rollback state: {} ({action})\n", sc.state_file));
    }
    out.push_str(&format!(
        "Runtime nodes: {}/{} converged ({} worker, {} builder; {} cluster control-plane ignored; {} poll(s){nudged})\n",
        n.converged_runtime_nodes, n.worker_nodes + n.builder_nodes, n.worker_nodes,
        n.builder_nodes, n.cluster_nodes, report.polls,
    ));
    let mut table = new_condensed_table(&[
        "ENVIRONMENT",
        "PREVIOUS",
        "OUTCOME",
        "BOUND RUNNABLE SBX",
        "BOUND IN-USE RELEASES",
        "TEMPLATE CAMPAIGNS",
    ]);
    for env in &report.environments {
        let prev = env
            .previous_state
            .map_or_else(|| "unset".into(), |s| s.to_string());
        table.add_row(vec![
            env.environment_ref.to_string(),
            prev,
            env.outcome.to_string(),
            env.bound.runnable_sandboxes.to_string(),
            env.bound.template_releases_in_use.to_string(),
            env.unfinished_template_campaigns.len().to_string(),
        ]);
    }
    out.push_str(&table.to_string());
    if !n.lagging_nodes.is_empty() {
        let mut t =
            new_condensed_table(&["LAGGING NODE", "NAME", "ROLE", "FENCE STATUS", "DETAIL"]);
        for node in &n.lagging_nodes {
            t.add_row(vec![
                node.node_id.to_string(),
                node.name.clone(),
                node.role.to_string(),
                node.fence_status.to_string(),
                node.detail_with_cordon_error(),
            ]);
        }
        out.push_str(&format!("\n{t}"));
    }
    append_titled_list(&mut out, "Fence gaps", &report.fence_gaps);
    append_titled_list(&mut out, "Warnings", &report.warnings);
    append_titled_list(&mut out, "Gate failures", &report.gate_failures);
    out
}
