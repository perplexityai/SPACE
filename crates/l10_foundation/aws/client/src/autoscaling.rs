use aws_smithy_xml::decode::{Document, try_data};
use aws_types::SdkConfig;

use crate::query::{
    AwsClientError, AwsQueryClient, AwsQueryService, QueryTransport, ReqwestTransport,
};

const TERMINATE_INSTANCE_ACTION: &str = "TerminateInstanceInAutoScalingGroup";
const AUTOSCALING_API_VERSION: &str = "2011-01-01";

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
    ) -> Result<Option<String>, AwsClientError> {
        if instance_id.trim().is_empty() {
            return Err(AwsClientError::Xml(
                "an explicit instance ID is required".into(),
            ));
        }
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
) -> Result<Option<String>, AwsClientError> {
    let invalid =
        || AwsClientError::Xml("incomplete or ambiguous Auto Scaling instance response".into());
    // ScopedDecoder skips tokenizer errors and does not validate matching end tags.
    // Validate the whole document before using any of its evidence.
    let mut stack = Vec::new();
    for token in xmlparser::Tokenizer::from(body) {
        use xmlparser::{ElementEnd, Token};
        match token.map_err(|error| AwsClientError::Xml(error.to_string()))? {
            Token::ElementStart { prefix, local, .. } => {
                stack.push((prefix.as_str(), local.as_str()))
            }
            Token::ElementEnd {
                end: ElementEnd::Close(prefix, local),
                ..
            } => {
                if stack.pop() != Some((prefix.as_str(), local.as_str())) {
                    return Err(invalid());
                }
            }
            Token::ElementEnd {
                end: ElementEnd::Empty,
                ..
            } => {
                stack.pop().ok_or_else(invalid)?;
            }
            _ => {}
        }
    }
    if !stack.is_empty() {
        return Err(invalid());
    }
    let mut document = Document::new(body);
    let mut root = document.root_element()?;
    if !root
        .start_el()
        .matches("DescribeAutoScalingInstancesResponse")
    {
        return Err(invalid());
    }
    let mut result_seen = false;
    let mut instances_seen = false;
    let mut state = None;
    while let Some(mut result) = root.next_tag() {
        if !result
            .start_el()
            .matches("DescribeAutoScalingInstancesResult")
        {
            continue;
        }
        if result_seen {
            return Err(invalid());
        }
        result_seen = true;
        while let Some(mut field) = result.next_tag() {
            match field.start_el().local() {
                "NextToken" => {
                    if !try_data(&mut field)?.is_empty() {
                        return Err(invalid());
                    }
                }
                "AutoScalingInstances" => {
                    if instances_seen {
                        return Err(invalid());
                    }
                    instances_seen = true;
                    while let Some(mut member) = field.next_tag() {
                        if !member.start_el().matches("member") || state.is_some() {
                            return Err(invalid());
                        }
                        let mut id = None;
                        while let Some(mut value) = member.next_tag() {
                            let slot = match value.start_el().local() {
                                "InstanceId" => &mut id,
                                "LifecycleState" => &mut state,
                                _ => continue,
                            };
                            if slot.is_some() {
                                return Err(invalid());
                            }
                            *slot = Some(try_data(&mut value)?.into_owned());
                            if value.next_tag().is_some() {
                                return Err(invalid());
                            }
                        }
                        if id.as_deref() != Some(instance_id)
                            || state.as_deref().is_none_or(str::is_empty)
                        {
                            return Err(invalid());
                        }
                    }
                }
                _ => {}
            }
        }
    }
    if !result_seen || !instances_seen {
        return Err(invalid());
    }
    Ok(state)
}

#[cfg(test)]
mod tests;
