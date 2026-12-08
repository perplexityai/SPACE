use aws_smithy_xml::decode::{Document, ScopedDecoder, XmlDecodeError, try_data};
use aws_types::SdkConfig;

use crate::query::{
    AwsClientError, AwsQueryClient, AwsQueryService, QueryTransport, ReqwestTransport,
};

const TERMINATE_INSTANCE_ACTION: &str = "TerminateInstanceInAutoScalingGroup";
const AUTOSCALING_API_VERSION: &str = "2011-01-01";

/// Lifecycle evidence returned for a single member of an Auto Scaling group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LifecycleState {
    InService,
    Standby,
    Terminating,
    TerminatingWait,
    TerminatingProceed,
    Terminated,
    Other(String),
}

impl From<&str> for LifecycleState {
    fn from(state: &str) -> Self {
        match state {
            "InService" => Self::InService,
            "Standby" => Self::Standby,
            "Terminating" => Self::Terminating,
            "Terminating:Wait" => Self::TerminatingWait,
            "Terminating:Proceed" => Self::TerminatingProceed,
            "Terminated" => Self::Terminated,
            other => Self::Other(other.to_owned()),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Client<T = ReqwestTransport> {
    query: AwsQueryClient<T>,
}

impl Client<ReqwestTransport> {
    pub fn from_config(config: &SdkConfig) -> Self {
        Self {
            query: AwsQueryClient::from_config(AwsQueryService::AutoScaling, config),
        }
    }
}

impl<T: QueryTransport> Client<T> {
    #[cfg(test)]
    pub(crate) fn with_transport(
        region: impl Into<String>,
        credentials_provider: aws_credential_types::provider::SharedCredentialsProvider,
        transport: T,
    ) -> Self {
        Self {
            query: AwsQueryClient::with_transport(
                AwsQueryService::AutoScaling,
                region,
                credentials_provider,
                transport,
            ),
        }
    }

    /// Read the lifecycle of exactly one instance; incomplete or ambiguous answers fail closed.
    pub async fn describe_auto_scaling_instance(
        &self,
        instance_id: &str,
    ) -> Result<Option<LifecycleState>, AwsClientError> {
        let body = self
            .query
            .send_action(
                "DescribeAutoScalingInstances",
                AUTOSCALING_API_VERSION,
                vec![("InstanceIds.member.1", instance_id.to_owned())],
            )
            .await?;
        parse_instance_lifecycle(&body, instance_id)
    }

    pub async fn terminate_instance_in_auto_scaling_group(
        &self,
        instance_id: &str,
        should_decrement_desired_capacity: bool,
    ) -> Result<(), AwsClientError> {
        self.query
            .send_action(
                TERMINATE_INSTANCE_ACTION,
                AUTOSCALING_API_VERSION,
                vec![
                    ("InstanceId", instance_id.to_string()),
                    (
                        "ShouldDecrementDesiredCapacity",
                        should_decrement_desired_capacity.to_string(),
                    ),
                ],
            )
            .await?;
        Ok(())
    }
}

fn parse_instance_lifecycle(
    body: &str,
    instance_id: &str,
) -> Result<Option<LifecycleState>, AwsClientError> {
    require_closed_root(body)?;
    let mut document = Document::new(body);
    let mut root = document.root_element()?;
    let mut found_instances = false;
    let mut lifecycle = None;

    while let Some(mut result) = root.next_tag() {
        if !result
            .start_el()
            .matches("DescribeAutoScalingInstancesResult")
        {
            continue;
        }
        while let Some(mut tag) = result.next_tag() {
            // Any token inside the element, text or not, is a page token.
            if tag.start_el().matches("NextToken") && tag.next().is_some() {
                return Err(invalid_lifecycle_evidence());
            }
            if !tag.start_el().matches("AutoScalingInstances") {
                continue;
            }
            found_instances = true;
            while let Some(mut member) = tag.next_tag() {
                if member.start_el().matches("member") {
                    if lifecycle.is_some() {
                        return Err(invalid_lifecycle_evidence());
                    }
                    lifecycle = Some(parse_lifecycle_member(&mut member, instance_id)?);
                }
            }
        }
    }
    if !found_instances {
        return Err(invalid_lifecycle_evidence());
    }
    Ok(lifecycle)
}

fn parse_lifecycle_member(
    decoder: &mut ScopedDecoder<'_, '_>,
    instance_id: &str,
) -> Result<LifecycleState, AwsClientError> {
    let mut found_id = false;
    let mut lifecycle = None;
    while let Some(mut tag) = decoder.next_tag() {
        match tag.start_el().local() {
            "InstanceId" => {
                if found_id || whole_text(&mut tag)? != instance_id {
                    return Err(invalid_lifecycle_evidence());
                }
                found_id = true;
            }
            "LifecycleState" => {
                let state = whole_text(&mut tag)?;
                if lifecycle.is_some() || state.is_empty() {
                    return Err(invalid_lifecycle_evidence());
                }
                lifecycle = Some(LifecycleState::from(state.as_ref()));
            }
            _ => {}
        }
    }
    if !found_id {
        return Err(invalid_lifecycle_evidence());
    }
    lifecycle.ok_or_else(invalid_lifecycle_evidence)
}

/// `ScopedDecoder::next_tag` ends a scope at the end of the input as it does
/// at the closing tag, and skips a tokenizer error, so a body cut off after
/// its member would still decode to evidence. Walk the same token stream
/// first: every token must parse, and the input must not end inside an
/// element. (A cut inside the root's own start tag leaves no root element.)
/// It does not compare tag names or validate attribute values: an answer
/// malformed in those ways is not what a cut-off body looks like.
fn require_closed_root(body: &str) -> Result<(), XmlDecodeError> {
    let mut depth = None;
    for token in Document::new(body) {
        depth = Some(token?.1);
    }
    match depth {
        Some(0) => Ok(()),
        _ => Err(XmlDecodeError::custom(
            "the document ends before its root element closes",
        )),
    }
}

fn invalid_lifecycle_evidence() -> AwsClientError {
    AwsClientError::Xml("incomplete or ambiguous Auto Scaling instance response".into())
}

/// The whole text of a decision field: its element's only token. `try_data`
/// skips comments, CDATA and processing instructions before the first text
/// token and leaves the rest unread, so it sees only the first token here, and
/// anything after that token refuses the field.
fn whole_text<'inp>(
    tag: &mut ScopedDecoder<'inp, '_>,
) -> Result<std::borrow::Cow<'inp, str>, AwsClientError> {
    let text = try_data(&mut tag.by_ref().take(1))?;
    if tag.next().is_some() {
        return Err(invalid_lifecycle_evidence());
    }
    Ok(text)
}

#[cfg(test)]
mod tests;
