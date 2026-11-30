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
    use xmlparser::{ElementEnd, Token};

    const ROOT: &str = "DescribeAutoScalingInstancesResponse";
    const RESULT: &str = "DescribeAutoScalingInstancesResult";
    const ITEMS: &str = "AutoScalingInstances";
    let mut stack = Vec::new();
    let mut root_seen = false;
    let mut result_seen = false;
    let mut instances_seen = false;
    let mut member_seen = false;
    let mut id_seen = false;
    let mut state_seen = false;
    let mut token_seen = false;
    let mut namespace_seen = false;
    let mut id = None;
    let mut state = None;
    // Lifecycle evidence needs plain scalars, not general XML content.
    // Consume every token once: scoped Smithy decoding can silently discard text,
    // CDATA and attribute errors. Never return evidence before the document ends.
    for token in xmlparser::Tokenizer::from(body) {
        let scalar = matches!(
            stack.last(),
            Some(&"InstanceId" | &"LifecycleState" | &"NextToken")
        );
        match token.map_err(|error| AwsClientError::Xml(error.to_string()))? {
            Token::ElementStart { prefix, local, .. } => {
                if !prefix.is_empty() || scalar {
                    return Err(invalid());
                }
                let name = local.as_str();
                let (parent, seen): (&[&str], &mut bool) = match name {
                    ROOT => (&[], &mut root_seen),
                    RESULT => (&[ROOT], &mut result_seen),
                    ITEMS => (&[ROOT, RESULT], &mut instances_seen),
                    "member" => (&[ROOT, RESULT, ITEMS], &mut member_seen),
                    "InstanceId" => (&[ROOT, RESULT, ITEMS, "member"], &mut id_seen),
                    "LifecycleState" => (&[ROOT, RESULT, ITEMS, "member"], &mut state_seen),
                    "NextToken" => (&[ROOT, RESULT], &mut token_seen),
                    _ => {
                        if stack.is_empty() || stack.last() == Some(&ITEMS) {
                            return Err(invalid());
                        }
                        stack.push(name);
                        continue;
                    }
                };
                if stack != parent || std::mem::replace(seen, true) {
                    return Err(invalid());
                }
                stack.push(name);
            }
            Token::Attribute {
                prefix,
                local,
                value,
                ..
            } => {
                // AWS uses only a default namespace on the response envelope.
                // Reject other attributes instead of leaving escapes unvalidated.
                if stack != [ROOT]
                    || !prefix.is_empty()
                    || local.as_str() != "xmlns"
                    || !matches!(
                        value.as_str(),
                        "https://autoscaling.amazonaws.com/doc/2011-01-01/"
                            | "http://autoscaling.amazonaws.com/doc/2011-01-01/"
                    )
                    || std::mem::replace(&mut namespace_seen, true)
                {
                    return Err(invalid());
                }
            }
            Token::ElementEnd { end, .. } => match end {
                ElementEnd::Close(prefix, local) => {
                    if !prefix.is_empty() || stack.pop() != Some(local.as_str()) {
                        return Err(invalid());
                    }
                }
                ElementEnd::Empty => {
                    stack.pop().ok_or_else(invalid)?;
                }
                ElementEnd::Open => {}
            },
            Token::Text { text } => {
                let text = text.as_str();
                let slot = match stack.last() {
                    Some(&"InstanceId") => &mut id,
                    Some(&"LifecycleState") => &mut state,
                    Some(&"NextToken") => return Err(invalid()),
                    _ => {
                        if !valid_metadata_text(text) {
                            return Err(invalid());
                        }
                        if !text.trim().is_empty()
                            && matches!(
                                stack.last(),
                                None | Some(&ROOT | &RESULT | &ITEMS | &"member")
                            )
                        {
                            return Err(invalid());
                        }
                        continue;
                    }
                };
                // Entity expansion is unnecessary for IDs and lifecycle names.
                if text.contains('&') || slot.replace(text.to_owned()).is_some() {
                    return Err(invalid());
                }
            }
            Token::Declaration { .. } => {}
            Token::Comment { .. } if !scalar => {}
            // CDATA, processing instructions and DTDs are outside this protocol.
            _ => return Err(invalid()),
        }
    }
    if !stack.is_empty()
        || !root_seen
        || !result_seen
        || !instances_seen
        || (member_seen
            && (id.as_deref() != Some(instance_id) || state.as_deref().is_none_or(str::is_empty)))
    {
        return Err(invalid());
    }
    Ok(state)
}

fn valid_metadata_text(text: &str) -> bool {
    let xml_char = |value: u32| matches!(value, 0x9 | 0xA | 0xD | 0x20..=0xD7FF | 0xE000..=0xFFFD | 0x10000..=0x10FFFF);
    // Validate without decoding: metadata must never supply lifecycle evidence.
    // xmlparser accepts unknown entities and replaces invalid numeric scalars.
    text.chars().all(|c| xml_char(u32::from(c)))
        && text.split('&').skip(1).all(|tail| {
            let Some((reference, _)) = tail.split_once(';') else {
                return false;
            };
            if matches!(reference, "amp" | "lt" | "gt" | "apos" | "quot") {
                return true;
            }
            let (digits, radix) = if let Some(digits) = reference.strip_prefix("#x") {
                (digits, 16)
            } else if let Some(digits) = reference.strip_prefix('#') {
                (digits, 10)
            } else {
                return false;
            };
            !digits.is_empty()
                && digits.bytes().all(|b| match radix {
                    16 => b.is_ascii_hexdigit(),
                    _ => b.is_ascii_digit(),
                })
                && u32::from_str_radix(digits, radix).is_ok_and(xml_char)
        })
}

#[cfg(test)]
mod tests;
