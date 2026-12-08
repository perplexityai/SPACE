//! Reads the EC2 instance type from the instance metadata service with an
//! IMDSv2 session token.

use std::time::Duration;

const AWS_IMDS_ENDPOINT: &str = "http://169.254.169.254";
const AWS_IMDS_TIMEOUT: Duration = Duration::from_secs(2);

#[async_trait::async_trait]
pub trait AwsInstanceTypeProvider: Send + Sync {
    async fn instance_type(&self) -> Result<String, String>;
}

pub struct AwsImdsInstanceTypeProvider {
    client: reqwest::Client,
    endpoint: String,
}

impl AwsImdsInstanceTypeProvider {
    pub fn new() -> Result<Self, String> {
        Self::build(AWS_IMDS_ENDPOINT.to_owned())
    }

    fn build(endpoint: String) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(AWS_IMDS_TIMEOUT)
            .build()
            .map_err(|error| format!("failed to build AWS IMDS client: {error}"))?;
        Ok(Self { client, endpoint })
    }

    #[cfg(test)]
    fn for_endpoint(endpoint: String) -> Result<Self, String> {
        Self::build(endpoint)
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.endpoint.trim_end_matches('/'))
    }
}

#[async_trait::async_trait]
impl AwsInstanceTypeProvider for AwsImdsInstanceTypeProvider {
    async fn instance_type(&self) -> Result<String, String> {
        let token_response = self
            .client
            .put(self.url("/latest/api/token"))
            .header("x-aws-ec2-metadata-token-ttl-seconds", "60")
            .send()
            .await
            .map_err(|error| format!("failed to request AWS IMDSv2 token: {error}"))?
            .error_for_status()
            .map_err(|error| format!("AWS IMDSv2 token request failed: {error}"))?;
        let token = token_response
            .text()
            .await
            .map_err(|error| format!("failed to read AWS IMDSv2 token: {error}"))?;
        if token.is_empty() {
            return Err("AWS IMDSv2 returned an empty token".into());
        }

        let instance_type_response = self
            .client
            .get(self.url("/latest/meta-data/instance-type"))
            .header("x-aws-ec2-metadata-token", token)
            .send()
            .await
            .map_err(|error| format!("failed to request AWS instance type from IMDSv2: {error}"))?
            .error_for_status()
            .map_err(|error| format!("AWS IMDSv2 instance-type request failed: {error}"))?;
        let instance_type = instance_type_response
            .text()
            .await
            .map_err(|error| format!("failed to read AWS instance type from IMDSv2: {error}"))?;
        let instance_type = instance_type.trim();
        if instance_type.is_empty() {
            return Err("AWS IMDSv2 returned an empty instance type".into());
        }
        Ok(instance_type.to_owned())
    }
}

#[cfg(test)]
mod tests;
