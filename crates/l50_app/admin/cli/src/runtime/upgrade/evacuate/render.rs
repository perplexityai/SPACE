use super::{EvacuateReport, append_titled_list, drain_engine_label, new_condensed_table, opt_env};

pub(super) fn render_evacuate_report(report: &EvacuateReport) -> String {
    let heading = match (report.dry_run, report.evacuated) {
        (true, true) => "Runtime upgrade 0-day evacuate (dry run): READY",
        (true, false) => "Runtime upgrade 0-day evacuate (dry run): BLOCKED BY GATES",
        (false, true) => "Runtime upgrade 0-day evacuate: SUBMITTED",
        (false, false) => "Runtime upgrade 0-day evacuate: INCOMPLETE",
    };
    let mut out = format!(
        "{heading}\nCluster: {} ({})\nPolicy generation: {} (default: {})\nTargeted nodes: {} across {} wave(s)\n",
        report.cluster_name,
        report.cluster_id,
        report.policy_generation,
        opt_env(report.default_environment_ref),
        report.selected_nodes,
        report.waves,
    );
    if report.nodes.is_empty() {
        if report.selected_nodes == 0 {
            out.push_str("No nodes matched the target selector.");
        } else {
            out.push_str("No target nodes were processed before evacuation stopped.");
        }
    } else {
        let mut table = new_condensed_table(&[
            "NODE", "NAME", "ROLE", "ENGINE", "OUTCOME", "PHASE", "DETAIL",
        ]);
        for n in &report.nodes {
            table.add_row(vec![
                n.node_id.to_string(),
                n.name.clone(),
                n.role.to_string(),
                drain_engine_label(n.engine).to_string(),
                n.outcome.to_string(),
                n.drain_phase.clone().unwrap_or_else(|| "-".to_string()),
                n.detail.clone().unwrap_or_default(),
            ]);
        }
        out.push_str(&table.to_string());
    }
    append_titled_list(&mut out, "Warnings", &report.warnings);
    append_titled_list(&mut out, "Gate failures", &report.gate_failures);
    out
}
