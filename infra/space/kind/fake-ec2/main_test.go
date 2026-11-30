package main

import (
	"encoding/xml"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func TestDescribeAutoScalingInstance(t *testing.T) {
	const id = "i-1234567890abcdef0"
	for _, tc := range []struct {
		name                       string
		named, marked, unavailable bool
		want                       string
		status                     int
	}{
		{name: "node", named: true, want: "InService", status: 200},
		{name: "marked node", named: true, marked: true, want: "Terminated", status: 200},
		{name: "marked only", marked: true, want: "Terminated", status: 200},
		{name: "absent", status: 200},
		{name: "lookup failed", unavailable: true, status: 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := node{}
			n.Spec.ProviderID = "aws:///us-west-2a/" + id
			f := &fakeEC2{region: "us-west-2", state: newInstances(), log: slog.New(slog.NewTextHandler(io.Discard, nil)), list: func() ([]node, error) {
				if tc.unavailable {
					return nil, errors.New("synthetic failure")
				}
				if tc.named {
					return []node{n}, nil
				}
				return nil, nil
			}}
			if tc.marked {
				f.state.terminate(id, "running")
			}
			form := url.Values{"Action": {"DescribeAutoScalingInstances"}, "Version": {"2011-01-01"}, "InstanceIds.member.1": {id}}
			req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=example/20260101/us-west-2/autoscaling/aws4_request")
			rec := httptest.NewRecorder()
			f.ServeHTTP(rec, req)
			if rec.Code != tc.status {
				t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
			}
			if tc.status != 200 {
				return
			}
			var response struct {
				XMLName xml.Name `xml:"DescribeAutoScalingInstancesResponse"`
				Members []struct {
					ID    string `xml:"InstanceId"`
					State string `xml:"LifecycleState"`
				} `xml:"DescribeAutoScalingInstancesResult>AutoScalingInstances>member"`
			}
			if err := xml.Unmarshal(rec.Body.Bytes(), &response); err != nil {
				t.Fatal(err)
			}
			if tc.want == "" {
				if len(response.Members) != 0 {
					t.Fatal(response.Members)
				}
				if !strings.Contains(rec.Body.String(), "<AutoScalingInstances>") {
					t.Fatal("missing empty membership container")
				}
				if _, err := f.terminate(id); !errors.Is(err, errNotInGroup) {
					t.Fatalf("unknown instance termination: %v", err)
				}
			} else if len(response.Members) != 1 || response.Members[0].ID != id || response.Members[0].State != tc.want {
				t.Fatal(response.Members)
			}
			if _, marked := f.state.marked(id); marked != tc.marked {
				t.Fatal("lookup changed termination state")
			}
		})
	}
}
