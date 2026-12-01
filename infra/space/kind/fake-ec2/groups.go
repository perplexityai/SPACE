// The group model and the request log, which a scenario sets and reads
// through the test control; see the package comment.

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// groupModel is what a scenario sets with `groups set`: the Auto Scaling
// groups the fixture models. Empty, the default, the fixture answers from
// the Nodes alone.
type groupModel struct {
	// Cluster is the EKS cluster the groups are node groups of (eks.go).
	Cluster string  `json:"cluster,omitempty"`
	Groups  []group `json:"groups"`
}

// group is one Auto Scaling group and the members it holds. It is also
// the EKS node group of that name (eks.go), whose instances are its members
// and the Nodes labelled eks.amazonaws.com/nodegroup=<name>.
type group struct {
	Name    string  `json:"name"`
	ASG     string  `json:"asg"`
	Scaling scaling `json:"scaling"`
	// Status is the node group's EKS status: ACTIVE when unset.
	Status  string   `json:"status,omitempty"`
	Taints  []taint  `json:"taints,omitempty"`
	Members []member `json:"members,omitempty"`
}

// taint is an EKS node group taint, as DescribeNodegroup answers it.
type taint struct {
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
	Effect string `json:"effect"`
}

// nodegroupStatuses are the EKS node group statuses a group may be set to.
var nodegroupStatuses = map[string]bool{
	"CREATING": true, "ACTIVE": true, "UPDATING": true, "DELETING": true,
	"CREATE_FAILED": true, "DELETE_FAILED": true, "DEGRADED": true,
}

// taintEffects are the effects of an EKS node group taint.
var taintEffects = map[string]bool{"NO_SCHEDULE": true, "NO_EXECUTE": true, "PREFER_NO_SCHEDULE": true}

type scaling struct {
	MinSize     int `json:"minSize"`
	DesiredSize int `json:"desiredSize"`
	MaxSize     int `json:"maxSize"`
}

// member is an instance the group holds. Auto Scaling answers its lifecycle
// state, and an accepted terminate moves it to Terminating:Wait without
// marking the instance, which keeps running until the test control's
// terminate marks it. Its next drop_terminate_responses accepted terminates
// are applied but get no response: the connection is closed instead.
type member struct {
	InstanceID string `json:"instance_id"`
	// Lifecycle is any non-empty state, so a scenario can answer one Auto
	// Scaling may add later.
	Lifecycle              string `json:"lifecycle"`
	DropTerminateResponses int    `json:"drop_terminate_responses,omitempty"`
}

// maxDroppedResponses bounds drop_terminate_responses.
const maxDroppedResponses = 3

// maxGroupModel bounds a group model, in bytes.
const maxGroupModel = 64 << 10

// maxLifecycle bounds a member's lifecycle state, in bytes.
const maxLifecycle = 64

func (m *groupModel) validate() error {
	names, asgs, ids := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, g := range m.Groups {
		switch {
		case g.Name == "" || names[g.Name]:
			return fmt.Errorf("group name %q is empty or repeated", g.Name)
		case g.ASG == "" || asgs[g.ASG]:
			return fmt.Errorf("group %s: asg %q is empty or repeated", g.Name, g.ASG)
		case g.Scaling.MinSize < 0 || g.Scaling.MinSize > g.Scaling.DesiredSize || g.Scaling.DesiredSize > g.Scaling.MaxSize ||
			g.Scaling.MaxSize < 1:
			// EKS's ranges, which UpdateNodegroupConfig (eks.go) also holds to.
			return fmt.Errorf("group %s: scaling must be 0 <= minSize <= desiredSize <= maxSize and maxSize >= 1", g.Name)
		}
		if g.Status != "" && !nodegroupStatuses[g.Status] {
			return fmt.Errorf("group %s: unknown status %q", g.Name, g.Status)
		}
		for _, t := range g.Taints {
			if t.Key == "" || !taintEffects[t.Effect] {
				return fmt.Errorf("group %s: taint %q needs a key and an effect NO_SCHEDULE, NO_EXECUTE or PREFER_NO_SCHEDULE", g.Name, t.Key)
			}
		}
		names[g.Name], asgs[g.ASG] = true, true
		for _, mem := range g.Members {
			switch {
			case !instanceIDForm.MatchString(mem.InstanceID) || ids[mem.InstanceID]:
				return fmt.Errorf("group %s: member %q is not an instance ID or is repeated", g.Name, mem.InstanceID)
			case mem.Lifecycle == "" || len(mem.Lifecycle) > maxLifecycle:
				return fmt.Errorf("group %s: member %s: lifecycle must be 1 to %d bytes", g.Name, mem.InstanceID, maxLifecycle)
			case mem.DropTerminateResponses < 0 || mem.DropTerminateResponses > maxDroppedResponses:
				return fmt.Errorf("group %s: member %s: drop_terminate_responses must be 0 to %d", g.Name, mem.InstanceID, maxDroppedResponses)
			}
			ids[mem.InstanceID] = true
		}
	}
	return nil
}

// groups holds the model; each set replaces it whole.
type groups struct {
	mu    sync.Mutex
	model groupModel
}

type groupsState struct {
	// BootID changes when the fixture restarts and forgets the model and
	// the request log.
	BootID string `json:"boot_id"`
	// LastSeq is the request log's last sequence number, read just before
	// the model was set (or read): every request that arrives after the
	// change has a later one. A request already in flight when the model
	// changed may be answered from the new model under an earlier number,
	// so a scenario sets the model before it starts what it watches.
	LastSeq uint64  `json:"last_seq"`
	Groups  []group `json:"groups"`
}

func (g *groups) set(m groupModel) []group {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.model = m
	return g.copyLocked()
}

func (g *groups) state() []group {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.copyLocked()
}

// copyLocked is a copy of the model's groups, never nil.
func (g *groups) copyLocked() []group {
	out := make([]group, 0, len(g.model.Groups))
	for _, grp := range g.model.Groups {
		grp.Members = append([]member(nil), grp.Members...)
		out = append(out, grp)
	}
	return out
}

// find is the member id names and its group, under g.mu.
func (g *groups) find(id string) (*group, *member) {
	for i := range g.model.Groups {
		grp := &g.model.Groups[i]
		for j := range grp.Members {
			if grp.Members[j].InstanceID == id {
				return grp, &grp.Members[j]
			}
		}
	}
	return nil, nil
}

// lifecycle is the lifecycle state and group of member id; false when no
// group holds it.
func (g *groups) lifecycle(id string) (state, asg string, ok bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	grp, mem := g.find(id)
	if mem == nil {
		return "", "", false
	}
	return mem.Lifecycle, grp.ASG, true
}

// memberTermination is what an Auto Scaling terminate did to a member.
type memberTermination struct {
	previous string
	desired  int
	// belowMin: refused, since decrementing would take desiredSize below
	// minSize; nothing changed.
	belowMin bool
	minSize  int
	// drop: applied, but the response is to be dropped.
	drop bool
}

// terminate applies Auto Scaling's terminate to member id: lifecycle
// Terminating:Wait, and desiredSize one lower when decrement is set. A
// member already terminating is accepted, and decremented, again. Real Auto
// Scaling refuses a decrement that would take desiredSize below minSize;
// so does this, changing nothing. False when no group holds id.
func (g *groups) terminate(id string, decrement bool) (memberTermination, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	grp, mem := g.find(id)
	if mem == nil {
		return memberTermination{}, false
	}
	t := memberTermination{previous: mem.Lifecycle, minSize: grp.Scaling.MinSize}
	if decrement && grp.Scaling.DesiredSize <= grp.Scaling.MinSize {
		t.belowMin, t.desired = true, grp.Scaling.DesiredSize
		return t, true
	}
	mem.Lifecycle = "Terminating:Wait"
	if decrement {
		grp.Scaling.DesiredSize--
	}
	if mem.DropTerminateResponses > 0 {
		mem.DropTerminateResponses--
		t.drop = true
	}
	t.desired = grp.Scaling.DesiredSize
	return t, true
}

// requestRecord is one request the EC2 listener's handler received,
// recorded when it arrives, before it is checked: what the controller
// called, never its headers or body. Action is one this fixture answers, or
// "unrecognised"; the instance is recorded only once the request names a
// valid one.
type requestRecord struct {
	Seq        uint64 `json:"seq"`
	Service    string `json:"service"`
	Action     string `json:"action,omitempty"`
	InstanceID string `json:"instance_id,omitempty"`
	Decrement  *bool  `json:"decrement,omitempty"`
	// Disposition is received while the request is in flight, then
	// answered (HTTP 200), refused (an error status) or dropped (the
	// connection closed with no response).
	Disposition string `json:"disposition"`
	Status      int    `json:"status,omitempty"`
}

// recordedActions are the actions a record names; any other is recorded as
// "unrecognised".
var recordedActions = map[string]bool{
	"DescribeInstances": true, "DescribeAutoScalingInstances": true, "TerminateInstanceInAutoScalingGroup": true,
	"DescribeAutoScalingGroups": true, "DescribeNodegroup": true, "UpdateNodegroupConfig": true,
}

// recordedServices are the services a record names, from the request's
// credential scope; any other is recorded as "".
var recordedServices = map[string]bool{"ec2": true, "autoscaling": true, "eks": true}

// canonical is set's own key equal to s, else fallback, so a record never
// keeps a string that shares memory with a request's header or body.
func canonical(set map[string]bool, s, fallback string) string {
	for k := range set {
		if k == s {
			return k
		}
	}
	return fallback
}

// maxRequests bounds the request log; the oldest records go first.
const maxRequests = 1024

// requestLog is a ring of the last maxRequests records: record seq is at
// (seq-1) % maxRequests.
type requestLog struct {
	mu      sync.Mutex
	last    uint64
	records [maxRequests]requestRecord
}

func (l *requestLog) open(service string) uint64 {
	service = canonical(recordedServices, service, "")
	l.mu.Lock()
	defer l.mu.Unlock()
	l.last++
	l.records[(l.last-1)%maxRequests] = requestRecord{Seq: l.last, Service: service, Disposition: "received"}
	return l.last
}

func (l *requestLog) lastSeq() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.last
}

// first is the oldest sequence number the log still holds, under l.mu.
func (l *requestLog) first() uint64 {
	if l.last > maxRequests {
		return l.last - maxRequests + 1
	}
	return 1
}

// update changes the record seq, unless it has been evicted.
func (l *requestLog) update(seq uint64, change func(*requestRecord)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if seq >= l.first() && seq <= l.last {
		change(&l.records[(seq-1)%maxRequests])
	}
}

// since is the records after seq after, in order; false when the log has
// evicted one of them.
func (l *requestLog) since(after uint64) ([]requestRecord, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if after >= l.last {
		return []requestRecord{}, true
	}
	from := max(after+1, l.first())
	if from > after+1 {
		return nil, false
	}
	records := []requestRecord{}
	for seq := from; seq <= l.last; seq++ {
		records = append(records, l.records[(seq-1)%maxRequests])
	}
	return records, true
}

type requestSeq struct{}

// withRecord opens r's record in the request log; note and answer change it.
func (f *fakeEC2) withRecord(r *http.Request) *http.Request {
	service := ""
	if parts := strings.Split(credentialScope(r.Header.Get("Authorization")), "/"); len(parts) == 3 {
		service = parts[1]
	}
	return r.WithContext(context.WithValue(r.Context(), requestSeq{}, f.requests.open(service)))
}

// note changes the log's record of r.
func (f *fakeEC2) note(r *http.Request, change func(*requestRecord)) {
	if seq, ok := r.Context().Value(requestSeq{}).(uint64); ok {
		f.requests.update(seq, change)
	}
}

// noteAction records r's action, canonicalised.
func (f *fakeEC2) noteAction(r *http.Request, action string) {
	action = canonical(recordedActions, action, "unrecognised")
	f.note(r, func(rec *requestRecord) { rec.Action = action })
}

// noteStatus records the status r is answered with.
func (f *fakeEC2) noteStatus(r *http.Request, status int) {
	f.note(r, func(rec *requestRecord) {
		rec.Status = status
		if status == http.StatusOK {
			rec.Disposition = "answered"
		} else {
			rec.Disposition = "refused"
		}
	})
}

// answer writes a successful answer to r, and records it.
func (f *fakeEC2) answer(w http.ResponseWriter, r *http.Request, body any) {
	f.noteStatus(r, http.StatusOK)
	writeXML(w, http.StatusOK, body)
}

// controlGroups is the test control's `groups set` and `groups reset`: the
// JSON model in the body replaces the one held; `{}` empties it.
func (f *fakeEC2) controlGroups(w http.ResponseWriter, r *http.Request) {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxGroupModel))
	dec.DisallowUnknownFields()
	var m groupModel
	if err := dec.Decode(&m); err != nil {
		http.Error(w, "unreadable group model: "+err.Error(), http.StatusBadRequest)
		return
	}
	if _, err := dec.Token(); err != io.EOF {
		http.Error(w, "the group model must be one JSON value, with nothing after it", http.StatusBadRequest)
		return
	}
	if err := m.validate(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	last := f.requests.lastSeq()
	st := groupsState{BootID: f.bootID, LastSeq: last, Groups: f.groups.set(m)}
	f.log.Info("group model set by test control", "groups", len(m.Groups), "last_seq", last)
	writeJSON(w, st)
}

// controlGroupsState is the test control's `groups show`.
func (f *fakeEC2) controlGroupsState(w http.ResponseWriter, _ *http.Request) {
	last := f.requests.lastSeq()
	writeJSON(w, groupsState{BootID: f.bootID, LastSeq: last, Groups: f.groups.state()})
}

type requestsAnswer struct {
	BootID   string          `json:"boot_id"`
	Requests []requestRecord `json:"requests"`
}

// controlRequests is the test control's `requests`: the records after seq
// `after`, refused with HTTP 410 when the log has evicted one of them.
func (f *fakeEC2) controlRequests(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 4<<10)
	after := uint64(0)
	if raw := r.FormValue("after"); raw != "" {
		n, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			http.Error(w, "after must be a sequence number", http.StatusBadRequest)
			return
		}
		after = n
	}
	records, ok := f.requests.since(after)
	if !ok {
		http.Error(w, fmt.Sprintf("records after %d were evicted from the log", after), http.StatusGone)
		return
	}
	writeJSON(w, requestsAnswer{BootID: f.bootID, Requests: records})
}

func writeJSON(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(body)
}

// groupsCommand is `groups set` (the model as JSON on stdin), `groups show`
// and `groups reset`.
func groupsCommand(args []string) error {
	fs := flag.NewFlagSet("space-kind-fake-ec2 groups", flag.ExitOnError)
	control := fs.String("control", defaultControl, "the running fixture's test control address")
	_ = fs.Parse(args)
	var path string
	var body io.Reader
	switch fs.Arg(0) {
	case "set":
		model, err := io.ReadAll(io.LimitReader(os.Stdin, maxGroupModel+1))
		if err != nil {
			return err
		}
		if len(model) > maxGroupModel {
			return fmt.Errorf("the group model on stdin is over %d bytes", maxGroupModel)
		}
		dec := json.NewDecoder(bytes.NewReader(model))
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return fmt.Errorf("the group model on stdin is not JSON: %w", err)
		}
		if _, err := dec.Token(); err != io.EOF {
			return errors.New("the group model on stdin must be one JSON value, with nothing after it")
		}
		path, body = "/groups", bytes.NewReader(model)
	case "reset":
		path, body = "/groups", strings.NewReader("{}")
	case "show":
		path, body = "/groups/state", strings.NewReader("")
	}
	if path == "" || fs.NArg() != 1 {
		return errors.New("usage: space-kind-fake-ec2 groups [-control addr] set|show|reset")
	}
	return postControl("http://"+*control+path, "application/json", body)
}

// requestsCommand prints the request log after a sequence number.
func requestsCommand(args []string) error {
	fs := flag.NewFlagSet("space-kind-fake-ec2 requests", flag.ExitOnError)
	control := fs.String("control", defaultControl, "the running fixture's test control address")
	after := fs.Uint64("after", 0, "print only the records after this sequence number")
	_ = fs.Parse(args)
	if fs.NArg() != 0 {
		return errors.New("usage: space-kind-fake-ec2 requests [-control addr] [-after seq]")
	}
	form := url.Values{"after": {strconv.FormatUint(*after, 10)}}
	return postControl("http://"+*control+"/requests", "application/x-www-form-urlencoded", strings.NewReader(form.Encode()))
}

// maxControlAnswer bounds what the CLI reads of a test control answer.
const maxControlAnswer = 4 << 20

func postControl(target, contentType string, body io.Reader) error {
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Post(target, contentType, body)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(io.LimitReader(resp.Body, maxControlAnswer+1))
	if err != nil {
		return err
	}
	if len(out) > maxControlAnswer {
		return fmt.Errorf("the test control's answer is over %d bytes", maxControlAnswer)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(out)))
	}
	_, err = os.Stdout.Write(out)
	return err
}
