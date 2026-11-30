use http::StatusCode;

use super::*;
use crate::query::QueryResponse;
use crate::query::test_support::{RecordingTransport, credentials_provider, parse_body};

#[tokio::test]
async fn terminate_instance_request_preserves_decrement_flag() {
    let transport = RecordingTransport::new(vec![QueryResponse::new(
        StatusCode::OK,
        r#"<TerminateInstanceInAutoScalingGroupResponse/>"#,
    )]);
    let client = Client::with_transport("us-west-2", credentials_provider(), transport.clone());

    client
        .terminate_instance_in_auto_scaling_group("i-abc123", false)
        .await
        .unwrap();

    let requests = transport.requests();
    assert_eq!(requests.len(), 1);
    let body = parse_body(&requests[0].body);
    assert_eq!(body["Action"], TERMINATE_INSTANCE_ACTION);
    assert_eq!(body["Version"], AUTOSCALING_API_VERSION);
    assert_eq!(body["InstanceId"], "i-abc123");
    assert_eq!(body["ShouldDecrementDesiredCapacity"], "false");
}

#[tokio::test]
async fn terminate_error_response_includes_code_and_message() {
    let transport = RecordingTransport::new(vec![QueryResponse::new(
        StatusCode::BAD_REQUEST,
        r#"
<ErrorResponse>
<Error>
<Code>ValidationError</Code>
<Message>instance is not in an Auto Scaling group</Message>
</Error>
</ErrorResponse>
"#,
    )]);
    let client = Client::with_transport("us-west-2", credentials_provider(), transport);

    let err = client
        .terminate_instance_in_auto_scaling_group("i-missing", true)
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("ValidationError"));
    assert!(msg.contains("instance is not in an Auto Scaling group"));
}

#[tokio::test]
async fn describe_one_instance_decodes_complete_evidence() {
    let member = "<member><InstanceId>i-1234567890abcdef0</InstanceId><LifecycleState>Terminating:Wait</LifecycleState><HealthStatus>HEALTHY</HealthStatus></member>";
    for (contents, expected) in [
        (
            format!("<AutoScalingInstances>{member}</AutoScalingInstances>"),
            Some("Terminating:Wait"),
        ),
        ("<AutoScalingInstances></AutoScalingInstances>".into(), None),
        ("<AutoScalingInstances/><NextToken/>".into(), None),
        (
            "<AutoScalingInstances/><NextToken></NextToken>".into(),
            None,
        ),
        (
            format!("<AutoScalingInstances>{member}</AutoScalingInstances><NextToken/>"),
            Some("Terminating:Wait"),
        ),
    ] {
        let body = format!(
            r#"<DescribeAutoScalingInstancesResponse xmlns="https://autoscaling.amazonaws.com/doc/2011-01-01/"><DescribeAutoScalingInstancesResult>{contents}</DescribeAutoScalingInstancesResult><ResponseMetadata><RequestId>example</RequestId></ResponseMetadata></DescribeAutoScalingInstancesResponse>"#
        );
        let transport = RecordingTransport::new(vec![QueryResponse::new(StatusCode::OK, body)]);
        let client = Client::with_transport("us-west-2", credentials_provider(), transport.clone());
        assert_eq!(
            client
                .describe_auto_scaling_instance("i-1234567890abcdef0")
                .await
                .unwrap()
                .as_deref(),
            expected
        );
        let requests = transport.requests();
        assert_eq!(requests.len(), 1);
        let body = parse_body(&requests[0].body);
        assert_eq!(body["Action"], "DescribeAutoScalingInstances");
        assert_eq!(body["Version"], AUTOSCALING_API_VERSION);
        assert_eq!(body["InstanceIds.member.1"], "i-1234567890abcdef0");
        assert_eq!(body.len(), 3);
    }
}

#[test]
fn describe_rejects_incomplete_or_ambiguous_evidence() {
    let member = "<member><InstanceId>i-1234567890abcdef0</InstanceId><LifecycleState>InService</LifecycleState></member>";
    let response = |contents: &str| {
        format!(
            "<DescribeAutoScalingInstancesResponse><DescribeAutoScalingInstancesResult>{contents}</DescribeAutoScalingInstancesResult></DescribeAutoScalingInstancesResponse>"
        )
    };
    let complete = response(&format!(
        "<AutoScalingInstances>{member}</AutoScalingInstances>"
    ));
    for body in [
        complete.replace("InService", "InService<!-- separator -->Bogus"),
        complete.replace("InService", "<![CDATA[InService]]>"),
        complete.replace("InService", "InService<?separator value?>Bogus"),
        complete.replace("</AutoScalingInstances>", "</AutoScalingInstances><NextToken>mo<!-- separator -->re</NextToken>"),
        complete.replace("</AutoScalingInstances>", "</AutoScalingInstances><NextToken> </NextToken>"),
        complete.replace("</AutoScalingInstances>", "</AutoScalingInstances><NextToken>&invalid;</NextToken>"),
        complete.replace("InService", "InService<![CDATA[Bogus]]>"),
        complete.replace("i-1234567890abcdef0", "i-1234567890<!-- separator -->abcdef0"),
        complete.replace("InService", "In&#83;ervice"),
        complete.replace("</InstanceId>", "</InstanceId><InstanceId>i-1234567890abcdef0</InstanceId>"),
        complete.replace("</DescribeAutoScalingInstancesResult>", "</DescribeAutoScalingInstancesResult><DescribeAutoScalingInstancesResult><AutoScalingInstances/></DescribeAutoScalingInstancesResult>"),
        complete.replace("</member>", "</member><member/>"),
        complete.replace("</member>", "</member><extra><member/></extra>"),
        complete.replace("</AutoScalingInstances>", "</AutoScalingInstances><NextToken/><NextToken/>"),
        complete.replace("</AutoScalingInstances>", "</AutoScalingInstances><NextToken><![CDATA[more]]></NextToken>"),
        complete.replace("</AutoScalingInstances>", "</AutoScalingInstances><NextToken><!-- separator -->more</NextToken>"),
        complete.replace("</AutoScalingInstances>", "</AutoScalingInstances><NextToken><nested>more</nested></NextToken>"),
        complete.replace("</AutoScalingInstances>", "</AutoScalingInstances><extra bad=\"&invalid;\"/><NextToken>more</NextToken>"),
        complete.replace("</AutoScalingInstances>", "</AutoScalingInstances><extra bad=\"&invalid;\"/><AutoScalingInstances/>"),
        complete.replace("</DescribeAutoScalingInstancesResponse>", "<extra><NextToken>more</NextToken></extra></DescribeAutoScalingInstancesResponse>"),
        complete.replace("</member>", "</x:member>"),
        "<WrongResponse/>".to_owned(),
        response(""),
        response("<AutoScalingInstances><member/></AutoScalingInstances>"),
        response(&format!(
            "<AutoScalingInstances>{member}{member}</AutoScalingInstances>"
        )),
        response(&format!(
            "<AutoScalingInstances>{member}</AutoScalingInstances><NextToken>more</NextToken>"
        )),
        response("<AutoScalingInstances/><NextToken>more</NextToken>"),
        complete.replace("i-1234567890abcdef0", "i-00000000000000000"),
        complete.replace("<LifecycleState>InService</LifecycleState>", ""),
        complete.replace("</member>", "</wrong>"),
        complete.replace(
            "InService</LifecycleState>",
            "InService<nested/></LifecycleState>",
        ),
        format!("{complete}{complete}"),
        complete.replace("</DescribeAutoScalingInstancesResponse>", ""),
        complete.replace(
            "</AutoScalingInstances>",
            "</AutoScalingInstances><AutoScalingInstances/>",
        ),
        complete.replace(
            "</LifecycleState>",
            "</LifecycleState><LifecycleState>Standby</LifecycleState>",
        ),
        format!("{complete}<broken"),
    ] {
        assert!(
            parse_instance_lifecycle(&body, "i-1234567890abcdef0").is_err(),
            "{body}"
        );
    }
}
