//! Thin `main` for `space-template-publish`. The job itself is
//! [`pplx_space_template_publisher`]; this binary only parses flags.

use clap::Parser;
use pplx_space_template_publisher::{
    PublishTag, SERVICE_NAME, TemplatePin, TemplatePublishRunConfig,
};

#[derive(Parser, Debug)]
#[command(
    name = "space-template-publish",
    about = "Publish and register a cluster's pinned template releases",
    version
)]
struct Cli {
    /// Template pin as `<name>@<content-hash>`, repeatable. Order is
    /// preserved, so a template may be listed after the one it derives from.
    #[arg(long = "template", value_name = "NAME@CONTENT_HASH", required = true)]
    templates: Vec<TemplatePin>,

    /// Destination bucket: this cluster's own template-artifacts bucket.
    #[arg(long)]
    bucket: String,

    /// Destination bucket region.
    #[arg(long)]
    region: String,

    /// Bucket already holding the pinned builds. Defaults to `--bucket`, which
    /// makes the copy step a no-op for a cluster that already has its own
    /// artifacts. A cluster in another account needs both a bucket policy on
    /// the source and this process's own read grant.
    #[arg(long)]
    source_bucket: Option<String>,

    /// Source bucket region. Defaults to `--region`.
    #[arg(long)]
    source_region: Option<String>,

    /// Extra tag to attach to published releases, repeatable. Pass `<tag>` to
    /// apply to every pinned template, or `<template>=<tag>` to scope a tag to
    /// one pinned template. When `--no-latest` is also passed, only matching
    /// tags (plus each release's own digest) are attached.
    #[arg(long = "tag", value_name = "TAG|TEMPLATE=TAG")]
    tags: Vec<PublishTag>,

    /// Do not attach or move the mutable `latest` tag. Requires at least one
    /// `--tag`.
    #[arg(long, requires = "tags")]
    no_latest: bool,
}

impl From<Cli> for TemplatePublishRunConfig {
    fn from(cli: Cli) -> Self {
        Self {
            templates: cli.templates,
            bucket: cli.bucket,
            region: cli.region,
            source_bucket: cli.source_bucket,
            source_region: cli.source_region,
            tags: cli.tags,
            no_latest: cli.no_latest,
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    pplx_space_common_cli::init_logging_with_startup_banner(SERVICE_NAME);

    // Returned rather than only logged: the Job's exit reason is what an
    // operator reads out of `kubectl logs`, and anyhow prints the whole source
    // chain while the default filter keeps library `info` traces quiet.
    Ok(pplx_space_template_publisher::run(cli.into()).await?)
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use pplx_space_template_publisher::TemplatePublishRunConfig;

    use super::Cli;

    fn seed_pin() -> String {
        format!("seed@sha256:{}", "ab".repeat(32))
    }

    #[test]
    fn cli_defaults_and_repeatable_tags() {
        let default_cli = Cli::try_parse_from([
            "space-template-publish",
            "--template",
            &seed_pin(),
            "--bucket",
            "dest-bucket",
            "--region",
            "us-east-1",
        ])
        .expect("default flags should parse");
        let default_cfg: TemplatePublishRunConfig = default_cli.into();
        assert!(default_cfg.tags.is_empty());
        assert!(!default_cfg.no_latest);

        let tagged_cli = Cli::try_parse_from([
            "space-template-publish",
            "--template",
            &seed_pin(),
            "--bucket",
            "dest-bucket",
            "--region",
            "us-east-1",
            "--tag",
            "release-1",
            "--tag",
            "seed=sha-abc1234",
            "--no-latest",
        ])
        .expect("repeatable --tag with --no-latest should parse");
        let tagged_cfg: TemplatePublishRunConfig = tagged_cli.into();
        assert_eq!(
            tagged_cfg
                .tags
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            vec!["release-1", "seed=sha-abc1234"],
        );
        assert!(tagged_cfg.no_latest);
    }

    #[test]
    fn cli_rejects_invalid_tags_and_bare_no_latest() {
        for bad in [
            "latest",
            "LATEST",
            "seed=latest",
            "=tag",
            "seed=",
            "seed=a=b",
        ] {
            Cli::try_parse_from([
                "space-template-publish",
                "--template",
                &seed_pin(),
                "--bucket",
                "dest-bucket",
                "--region",
                "us-east-1",
                "--tag",
                bad,
            ])
            .expect_err(&format!("--tag {bad} must fail parsing"));
        }
        Cli::try_parse_from([
            "space-template-publish",
            "--template",
            &seed_pin(),
            "--bucket",
            "dest-bucket",
            "--region",
            "us-east-1",
            "--no-latest",
        ])
        .expect_err("--no-latest without --tag must fail closed");
    }
}
