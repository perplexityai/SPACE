// The node group calls a worker rollout makes (scripts/space-rollout-mng.py),
// answered from the group model (groups.go) while one is set:
//
//   - EKS DescribeNodegroup and UpdateNodegroupConfig, the REST-JSON
//     /clusters/{cluster}/node-groups/{name}[/update-config], for a group of
//     the model's cluster: its status, scaling sizes, Auto Scaling group and
//     declared taints. An update sets the sizes at once and leaves the
//     group's status as it was; Kind adds no Node when desiredSize grows;
//   - Auto Scaling DescribeAutoScalingGroups: each group with its sizes and
//     the instances instancesOf lists;
//   - EC2 DescribeInstances by InstanceId.N: each instance as the instance-id
//     filter answers it, and InvalidInstanceID.NotFound for an ID no Node
//     names and none is marked, as EC2 refuses the whole call.
//
// With no model set, none of these is answered: each is refused as before,
// so a call the controller starts making still shows up as an error. A
// group's instances are its members and the Nodes labelled
// eks.amazonaws.com/nodegroup=<name>.

package main

import (
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// eksPath is an EKS node group path; with /update-config, its update.
var eksPath = regexp.MustCompile(`^/clusters/([^/]+)/node-groups/([^/]+)(/update-config)?$`)

// withNodeGroups answers EKS node group calls while a group model is set,
// and hands every other request, and every request while none is, to next.
func (f *fakeEC2) withNodeGroups(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if eksPath.MatchString(r.URL.EscapedPath()) && f.groups.active() {
			f.serveEKS(w, f.withRecord(r))
			return
		}
		next.ServeHTTP(w, r)
	})
}

type eksAutoScalingGroup struct {
	Name string `json:"name"`
}

type eksNodegroup struct {
	NodegroupName string  `json:"nodegroupName"`
	ClusterName   string  `json:"clusterName"`
	Status        string  `json:"status"`
	ScalingConfig scaling `json:"scalingConfig"`
	Resources     struct {
		AutoScalingGroups []eksAutoScalingGroup `json:"autoScalingGroups"`
	} `json:"resources"`
	// Omitted when the group declares none, as EKS answers.
	Taints []taint `json:"taints,omitempty"`
}

// eksScaling is an UpdateNodegroupConfig scalingConfig: a size it leaves out
// keeps its value, as EKS keeps it.
type eksScaling struct {
	MinSize     *int `json:"minSize"`
	DesiredSize *int `json:"desiredSize"`
	MaxSize     *int `json:"maxSize"`
}

// writeEKS writes and records an EKS answer to r: JSON, and for an error
// its type in the header the SDKs read it from.
func (f *fakeEC2) writeEKS(w http.ResponseWriter, r *http.Request, status int, errorType string, body any) {
	f.noteStatus(r, status)
	w.Header().Set("Content-Type", "application/json")
	if errorType != "" {
		w.Header().Set("X-Amzn-Errortype", errorType)
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// serveEKS answers DescribeNodegroup and UpdateNodegroupConfig for a group
// of the model's cluster.
func (f *fakeEC2) serveEKS(w http.ResponseWriter, r *http.Request) {
	reqID := newRequestID()
	entry := []any{"request_id", reqID, "remote", r.RemoteAddr, "path", r.URL.Path}
	fail := func(status int, errorType, message string) {
		f.log.Warn("refused", append(entry, "status", status, "code", errorType, "message", message)...)
		f.writeEKS(w, r, status, errorType, map[string]string{"message": message})
	}
	m := eksPath.FindStringSubmatch(r.URL.EscapedPath())
	update := m[3] != ""
	action := "DescribeNodegroup"
	if update {
		action = "UpdateNodegroupConfig"
	}
	entry = append(entry, "action", action)
	f.noteAction(r, action)
	if scope := credentialScope(r.Header.Get("Authorization")); scope != f.region+"/eks/aws4_request" {
		fail(http.StatusForbidden, "InvalidSignatureException",
			fmt.Sprintf("request is not signed for eks in %s (scope %q)", f.region, scope))
		return
	}
	if want := map[bool]string{false: http.MethodGet, true: http.MethodPost}[update]; r.Method != want {
		fail(http.StatusMethodNotAllowed, "InvalidRequestException", action+" takes "+want+", not "+r.Method)
		return
	}
	if r.URL.RawQuery != "" {
		fail(http.StatusBadRequest, "InvalidParameterException", "this fake takes no query parameters")
		return
	}
	cluster, err := url.PathUnescape(m[1])
	if err != nil {
		fail(http.StatusBadRequest, "InvalidParameterException", "unreadable cluster name")
		return
	}
	name, err := url.PathUnescape(m[2])
	if err != nil {
		fail(http.StatusBadRequest, "InvalidParameterException", "unreadable node group name")
		return
	}
	entry = append(entry, "cluster", cluster, "nodegroup", name)
	if cluster != f.groups.cluster() {
		fail(http.StatusNotFound, "ResourceNotFoundException", "No cluster found for name: "+cluster+".")
		return
	}
	grp, ok := f.groups.byName(cluster, name)
	if !ok {
		fail(http.StatusNotFound, "ResourceNotFoundException", "No node group found for name: "+name+".")
		return
	}
	if !update {
		ng := eksNodegroup{NodegroupName: grp.Name, ClusterName: cluster, Status: grp.Status,
			ScalingConfig: grp.Scaling, Taints: grp.Taints}
		ng.Resources.AutoScalingGroups = []eksAutoScalingGroup{{Name: grp.ASG}}
		f.log.Info("answered", append(entry, "status", http.StatusOK, "node_group_status", grp.Status,
			"min_size", grp.Scaling.MinSize, "desired_size", grp.Scaling.DesiredSize, "max_size", grp.Scaling.MaxSize)...)
		f.writeEKS(w, r, http.StatusOK, "", map[string]any{"nodegroup": ng})
		return
	}

	var body struct {
		ScalingConfig      *eksScaling `json:"scalingConfig"`
		ClientRequestToken string      `json:"clientRequestToken"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil || body.ScalingConfig == nil {
		fail(http.StatusBadRequest, "InvalidParameterException", "this fake answers only a scalingConfig update")
		return
	}
	s, err := f.groups.updateScaling(cluster, name, func(s scaling) (scaling, error) {
		for _, size := range []struct {
			into *int
			from *int
		}{{&s.MinSize, body.ScalingConfig.MinSize}, {&s.DesiredSize, body.ScalingConfig.DesiredSize}, {&s.MaxSize, body.ScalingConfig.MaxSize}} {
			if size.from != nil {
				*size.into = *size.from
			}
		}
		// EKS's ranges: minSize and desiredSize from 0, maxSize from 1.
		if s.MinSize < 0 || s.MaxSize < 1 || s.DesiredSize < s.MinSize || s.DesiredSize > s.MaxSize {
			return s, fmt.Errorf("scalingConfig must have 0 <= minSize <= desiredSize <= maxSize and maxSize >= 1, not %d/%d/%d",
				s.MinSize, s.DesiredSize, s.MaxSize)
		}
		return s, nil
	})
	switch {
	case errors.Is(err, errNoGroup):
		fail(http.StatusNotFound, "ResourceNotFoundException", "No node group found for name: "+name+".")
		return
	case err != nil:
		fail(http.StatusBadRequest, "InvalidParameterException", err.Error())
		return
	}
	f.log.Info("updated node group", append(entry, "status", http.StatusOK,
		"min_size", s.MinSize, "desired_size", s.DesiredSize, "max_size", s.MaxSize)...)
	f.writeEKS(w, r, http.StatusOK, "", map[string]any{"update": map[string]any{
		"id": reqID, "status": "InProgress", "type": "ConfigUpdate", "errors": []any{},
	}})
}

type asgGroupInstance struct {
	InstanceID           string `xml:"InstanceId"`
	AvailabilityZone     string `xml:"AvailabilityZone"`
	LifecycleState       string `xml:"LifecycleState"`
	HealthStatus         string `xml:"HealthStatus"`
	ProtectedFromScaleIn bool   `xml:"ProtectedFromScaleIn"`
}

type asgGroup struct {
	Name            string             `xml:"AutoScalingGroupName"`
	MinSize         int                `xml:"MinSize"`
	MaxSize         int                `xml:"MaxSize"`
	DesiredCapacity int                `xml:"DesiredCapacity"`
	Instances       []asgGroupInstance `xml:"Instances>member"`
}

type describeAutoScalingGroupsResponse struct {
	XMLName   xml.Name   `xml:"DescribeAutoScalingGroupsResponse"`
	Xmlns     string     `xml:"xmlns,attr"`
	Groups    []asgGroup `xml:"DescribeAutoScalingGroupsResult>AutoScalingGroups>member"`
	RequestID string     `xml:"ResponseMetadata>RequestId"`
}

var asgNameParam = regexp.MustCompile(`^AutoScalingGroupNames\.member\.[1-9][0-9]*$`)

// describeAutoScalingGroups answers DescribeAutoScalingGroups from the
// group model, in one page; false, having answered nothing, while none is
// set.
func (f *fakeEC2) describeAutoScalingGroups(w http.ResponseWriter, r *http.Request, form url.Values, reqID string, entry []any, fail failFunc) bool {
	if !f.groups.active() {
		return false
	}
	want := map[string]bool{}
	for param, values := range form {
		switch {
		case param == "Action", param == "Version":
		case param == "MaxRecords":
			if n, err := strconv.Atoi(form.Get(param)); err != nil || n < 1 || n > 100 {
				fail(http.StatusBadRequest, "ValidationError", "MaxRecords must be 1 to 100")
				return true
			}
		case asgNameParam.MatchString(param):
			if len(values) != 1 || values[0] == "" {
				fail(http.StatusBadRequest, "ValidationError", "expected one group name for "+param)
				return true
			}
			want[values[0]] = true
		default:
			// NextToken among them: one page holds every group, so this
			// fake never hands one out.
			fail(http.StatusBadRequest, "ValidationError", "unsupported parameter "+param)
			return true
		}
	}
	nodes, err := f.list()
	if err != nil {
		fail(http.StatusServiceUnavailable, "Unavailable", "the Kubernetes API did not answer: "+err.Error())
		return true
	}
	resp := describeAutoScalingGroupsResponse{Xmlns: asgNS, RequestID: reqID}
	for _, st := range f.groups.state() {
		if len(want) > 0 && !want[st.ASG] {
			continue // Auto Scaling leaves out a name it doesn't hold.
		}
		grp, ok := f.groups.byASG(st.ASG)
		if !ok {
			continue
		}
		out := asgGroup{Name: grp.ASG, MinSize: grp.Scaling.MinSize, MaxSize: grp.Scaling.MaxSize,
			DesiredCapacity: grp.Scaling.DesiredSize}
		for _, inst := range f.instancesOf(grp, nodes) {
			out.Instances = append(out.Instances, asgGroupInstance{InstanceID: inst.InstanceID,
				AvailabilityZone: inst.AvailabilityZone, LifecycleState: inst.LifecycleState, HealthStatus: "Healthy"})
		}
		resp.Groups = append(resp.Groups, out)
	}
	f.log.Info("answered", append(entry, "status", http.StatusOK, "groups", len(resp.Groups))...)
	f.answer(w, r, resp)
	return true
}

var instanceIDParam = regexp.MustCompile(`^InstanceId\.[1-9][0-9]*$`)

// describeByInstanceIDs answers DescribeInstances by InstanceId.N; false,
// having answered nothing, while no group model is set or the request names
// no instance ID.
func (f *fakeEC2) describeByInstanceIDs(w http.ResponseWriter, r *http.Request, form url.Values, reqID string, entry []any, fail failFunc) bool {
	if !f.groups.active() || form.Get("InstanceId.1") == "" {
		return false
	}
	byIndex := map[int]string{}
	for param, values := range form {
		switch {
		case param == "Action", param == "Version":
		case instanceIDParam.MatchString(param):
			if len(values) != 1 || !instanceIDForm.MatchString(values[0]) {
				fail(http.StatusBadRequest, "InvalidInstanceID.Malformed", "not an instance ID: "+strings.Join(values, ","))
				return true
			}
			n, _ := strconv.Atoi(strings.TrimPrefix(param, "InstanceId."))
			byIndex[n] = values[0]
		case param == "MaxResults":
			fail(http.StatusBadRequest, "InvalidParameterCombination",
				"The parameter instancesSet cannot be used with the parameter maxResults")
			return true
		default:
			fail(http.StatusBadRequest, "InvalidParameterValue", "unsupported parameter "+param)
			return true
		}
	}
	// In InstanceId.N order, as the caller listed them.
	ids := make([]string, 0, len(byIndex))
	for _, n := range slices.Sorted(maps.Keys(byIndex)) {
		ids = append(ids, byIndex[n])
	}
	resp := describeInstancesResponse{Xmlns: ec2NS, RequestID: reqID}
	for _, id := range ids {
		matched, err := f.instancesByID(id)
		if err != nil {
			fail(http.StatusServiceUnavailable, "Unavailable", "the Kubernetes API did not answer: "+err.Error())
			return true
		}
		if len(matched) == 0 {
			fail(http.StatusBadRequest, "InvalidInstanceID.NotFound", fmt.Sprintf("The instance ID '%s' does not exist", id))
			return true
		}
		for _, inst := range matched {
			resp.Reservations = append(resp.Reservations,
				reservation{ReservationID: "r-" + inst.InstanceID[2:], Instances: []instance{inst}})
		}
	}
	f.log.Info("answered", append(entry, "status", http.StatusOK, "instance_ids", strings.Join(ids, ","),
		"answer", answerOf(matchedOf(resp)))...)
	f.answer(w, r, resp)
	return true
}

// matchedOf is every instance resp lists.
func matchedOf(resp describeInstancesResponse) []instance {
	var out []instance
	for _, res := range resp.Reservations {
		out = append(out, res.Instances...)
	}
	return out
}

// nodegroupLabel is the label naming a Node's node group.
const nodegroupLabel = "eks.amazonaws.com/nodegroup"

// nodeLabels is a Node's labels. Read leniently: labels it can't read are
// none, so they never fail the Node list the other answers read.
type nodeLabels map[string]string

func (l *nodeLabels) UnmarshalJSON(b []byte) error {
	var m map[string]string
	if json.Unmarshal(b, &m) != nil {
		m = nil
	}
	*l = m
	return nil
}

// active is whether a model is set: with none, every call above is refused
// as it is without this file.
func (g *groups) active() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.model.Groups) > 0
}

// cluster is the EKS cluster the model's groups belong to.
func (g *groups) cluster() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.model.Cluster
}

// byName is a copy of cluster's group of that name, its status defaulted.
// The cluster is checked under the same lock as the copy, so a model
// replaced by one for another cluster since the request was checked has no
// such group.
func (g *groups) byName(cluster, name string) (group, bool) {
	return g.lookup(func(grp *group) bool { return g.model.Cluster == cluster && grp.Name == name })
}

// byASG is a copy of the group whose Auto Scaling group is asg.
func (g *groups) byASG(asg string) (group, bool) {
	return g.lookup(func(grp *group) bool { return grp.ASG == asg })
}

func (g *groups) lookup(match func(*group) bool) (group, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for i := range g.model.Groups {
		if grp := &g.model.Groups[i]; match(grp) {
			out := *grp
			out.Taints = append([]taint(nil), grp.Taints...)
			out.Members = append([]member(nil), grp.Members...)
			if out.Status == "" {
				out.Status = "ACTIVE"
			}
			return out, true
		}
	}
	return group{}, false
}

var errNoGroup = errors.New("no such group")

// updateScaling replaces the scaling of cluster's group of that name with
// what apply makes of it, under the same lock as a modeled terminate's
// decrement, so neither overwrites the other. apply's error leaves it as it
// was; errNoGroup when there is no such group, including when the model was
// replaced by one for another cluster since the request was checked.
func (g *groups) updateScaling(cluster, name string, apply func(scaling) (scaling, error)) (scaling, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.model.Cluster != cluster {
		return scaling{}, errNoGroup
	}
	for i := range g.model.Groups {
		if grp := &g.model.Groups[i]; grp.Name == name {
			s, err := apply(grp.Scaling)
			if err != nil {
				return grp.Scaling, err
			}
			grp.Scaling = s
			return s, nil
		}
	}
	return scaling{}, errNoGroup
}

// groupInstance is one instance of a group as Auto Scaling lists it.
type groupInstance struct {
	InstanceID       string
	LifecycleState   string
	AvailabilityZone string
}

// instancesOf is what Auto Scaling lists for grp: its members and the
// instances behind the Nodes labelled with its name, each in its lifecycle
// state (a mark first, then the member's, then InService), in member then
// Node order. Terminated instances have left the group and are not listed.
// A Node's zone is its AWS providerID's; a member no Node names has none.
func (f *fakeEC2) instancesOf(grp group, nodes []node) []groupInstance {
	var out []groupInstance
	seen := map[string]bool{}
	add := func(id, zone string) {
		if seen[id] {
			return
		}
		seen[id] = true
		lifecycle := "InService"
		if _, marked := f.state.marked(id); marked {
			lifecycle = "Terminated"
		} else if held, _, ok := f.groups.lifecycle(id); ok {
			lifecycle = held
		}
		if lifecycle != "Terminated" {
			out = append(out, groupInstance{InstanceID: id, LifecycleState: lifecycle, AvailabilityZone: zone})
		}
	}
	zones := map[string]string{}
	for i := range nodes {
		zones[f.instanceOf(&nodes[i]).InstanceID] = providerZone(nodes[i].Spec.ProviderID)
	}
	for _, mem := range grp.Members {
		add(mem.InstanceID, zones[mem.InstanceID])
	}
	for i := range nodes {
		if nodes[i].Metadata.Labels[nodegroupLabel] == grp.Name {
			id := f.instanceOf(&nodes[i]).InstanceID
			add(id, zones[id])
		}
	}
	return out
}

// providerZone is the zone an AWS providerID (aws:///<zone>/<id>) names, or "".
func providerZone(providerID string) string {
	rest, ok := strings.CutPrefix(providerID, "aws:///")
	if !ok || providerInstanceID(providerID) == "" {
		return ""
	}
	zone, _, _ := strings.Cut(rest, "/")
	return zone
}
