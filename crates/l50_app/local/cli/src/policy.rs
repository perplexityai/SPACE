use anyhow::{Context, Result, bail};
use pplx_space_local_client::{LocalApiClient, proto};
use pplx_space_net_common::{NetworkPolicyV1, proto::NetworkPolicySource};
use std::{io::Read, path::PathBuf};

#[derive(Clone, Copy, clap::ValueEnum)]
pub(super) enum Mode {
    Open,
    Close,
}
impl Mode {
    pub(super) fn policy(self) -> NetworkPolicyV1 {
        match self {
            Self::Open => NetworkPolicyV1::allow_all(),
            Self::Close => NetworkPolicyV1::deny_all(),
        }
    }
}
#[derive(clap::Args)]
pub(super) struct Args {
    #[arg(required_unless_present = "template", conflicts_with = "template")]
    id: Option<String>,
    #[arg(long)]
    template: Option<String>,
    #[arg(long,value_enum,conflicts_with_all=["clear","file"])]
    set: Option<Mode>,
    /// Read a SPACE V1 policy from a JSON file.
    #[arg(long, conflicts_with = "clear")]
    file: Option<PathBuf>,
    /// Remove the sandbox override and follow the template again.
    #[arg(long, requires = "id")]
    clear: bool,
}
pub(super) fn read(mode: Option<Mode>, file: Option<PathBuf>) -> Result<Option<NetworkPolicyV1>> {
    if let Some(path) = file {
        let mut data = Vec::new();
        std::fs::File::open(path)?
            .take(65537)
            .read_to_end(&mut data)?;
        if data.len() > 65536 {
            bail!("policy exceeds 64 KiB");
        }
        let keys: serde_json::Map<String, serde_json::Value> = serde_json::from_slice(&data)?;
        if keys.keys().any(|k| {
            !matches!(
                k.as_str(),
                "version"
                    | "egress"
                    | "tls_interception"
                    | "tls_interception_exemptions"
                    | "network_credential_rules"
            )
        }) {
            bail!("unknown network policy field")
        }
        Ok(Some(serde_json::from_slice(&data)?))
    } else {
        Ok(mode.map(Mode::policy))
    }
}
pub(super) async fn run(api: &mut LocalApiClient, args: Args) -> Result<()> {
    use proto::{network_policy_target::Target, set_network_policy_request::Change};
    let target = proto::NetworkPolicyTarget {
        target: Some(match (args.id, args.template) {
            (Some(id), None) => Target::SandboxId(id),
            (None, Some(name)) => Target::Template(name),
            _ => bail!("choose one sandbox or template"),
        }),
    };
    let policy = read(args.set, args.file)?;
    let change = policy
        .as_ref()
        .map(|p| Change::Policy(p.into()))
        .or_else(|| args.clear.then_some(Change::Clear(true)));
    let template = matches!(target.target, Some(Target::Template(_)));
    let p = if change.is_some() {
        api.set_network_policy(proto::SetNetworkPolicyRequest {
            target: Some(target),
            change,
        })
        .await?
        .into_inner()
    } else {
        api.get_network_policy(target).await?.into_inner()
    };
    let source = match p.source() {
        NetworkPolicySource::Template => "template",
        NetworkPolicySource::Override => "own",
        _ => "unknown",
    };
    let value =
        NetworkPolicyV1::try_from(p.effective.as_ref().context("missing effective policy")?)?;
    println!("source: {source}\ndesired revision: {}", p.desired_revision);
    if !template {
        println!(
            "applied revision: {}",
            p.applied_revision
                .map_or_else(|| "unconfirmed".into(), |r| r.to_string())
        );
    }
    println!("policy: {}", serde_json::to_string(&value)?);
    Ok(())
}
