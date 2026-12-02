use pplx_space_metrics_emit::tag;

pub mod api;

/// The `backend`, `result` and optional `template` tags every sandbox metric carries.
pub fn sandbox_tags(backend: &str, template: Option<&str>, result: &str) -> Vec<String> {
    let mut tags = vec![tag("backend", backend), tag("result", result)];
    if let Some(template) = template {
        tags.push(tag("template", template));
    }
    tags
}
