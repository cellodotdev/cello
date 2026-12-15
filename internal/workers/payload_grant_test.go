package workers

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/cellodotdev/cello/internal/platform/authn"
)

func TestTaskReadsIncludePayloadsOnlyForPayloadReaders(t *testing.T) {
	reader := authn.Principal{Username: "u", Namespace: "ops", ServiceAccount: "reader", ClusterWide: true, PayloadReader: true}
	plain := authn.Principal{Username: "u", Namespace: "ops", ServiceAccount: "plain", ClusterWide: true}
	withPayloads := Task{ID: taskID, Name: "x", State: StateSucceeded, Input: json.RawMessage(`{"email":"a@b.c"}`), InputRef: "inputs/k",
		Output: json.RawMessage(`{"score":1}`), OutputRef: "tasks/" + taskID + "/output", ErrorMessage: "bad record"}
	nullInput := Task{ID: taskID, Name: "x", State: StateQueued, Input: json.RawMessage(`null`)}

	tests := []struct {
		name      string
		principal authn.Principal
		task      Task
		method    string
		path      string
		body      string
		wantKeys  []string
		noKeys    []string
	}{
		{name: "reader gets every payload", principal: reader, task: withPayloads, method: "GET", path: "/v1/tasks/" + taskID,
			wantKeys: []string{"input", "inputRef", "output", "outputRef", "error"}},
		{name: "other caller gets none", principal: plain, task: withPayloads, method: "GET", path: "/v1/tasks/" + taskID,
			wantKeys: []string{"id", "name", "state", "error"}, noKeys: []string{"input", "inputRef", "output", "outputRef"}},
		{name: "reader of a null input", principal: reader, task: nullInput, method: "GET", path: "/v1/tasks/" + taskID, wantKeys: []string{"input"}},
		{name: "other caller of a null input", principal: plain, task: nullInput, method: "GET", path: "/v1/tasks/" + taskID, noKeys: []string{"input"}},
		{name: "enqueue echoes the input to a reader", principal: reader, task: nullInput, method: "POST", path: "/v1/tasks", body: `{"name":"x","input":{"a":1}}`, wantKeys: []string{"input"}},
		{name: "enqueue does not echo the input to another caller", principal: plain, task: nullInput, method: "POST", path: "/v1/tasks", body: `{"name":"x","input":{"a":1}}`, noKeys: []string{"input"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fake{task: tt.task}
			rec := doAs(t, newMux(f, NewWaker(), testTiming()), &tt.principal, tt.method, tt.path, tt.body)
			if rec.Code != http.StatusOK && rec.Code != http.StatusCreated {
				t.Fatalf("status = %d; body %s", rec.Code, rec.Body)
			}
			var got map[string]json.RawMessage
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			for _, k := range tt.wantKeys {
				if _, ok := got[k]; !ok {
					t.Errorf("response lacks %q: %s", k, rec.Body)
				}
			}
			for _, k := range tt.noKeys {
				if _, ok := got[k]; ok {
					t.Errorf("response has %q: %s", k, rec.Body)
				}
			}
		})
	}
}

func TestResultBoundsTheErrorMessage(t *testing.T) {
	long := strings.Repeat("é", 3000) // 6000 bytes, two per character
	exact := strings.Repeat("a", maxErrorMessageBytes)
	tests := []struct {
		name    string
		status  string
		message string
		want    string
	}{
		{name: "failed, cut at a character boundary", status: "failed", message: long, want: strings.Repeat("é", maxErrorMessageBytes/2)},
		{name: "retry, cut at a character boundary", status: "retry", message: long, want: strings.Repeat("é", maxErrorMessageBytes/2)},
		{name: "at the limit it stays whole", status: "failed", message: exact, want: exact},
		{name: "a boundary inside the limit moves back", status: "failed", message: "x" + strings.Repeat("é", maxErrorMessageBytes), want: "x" + strings.Repeat("é", (maxErrorMessageBytes-1)/2)},
		{name: "short text is unchanged", status: "failed", message: "boom", want: "boom"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fake{}
			body, _ := json.Marshal(map[string]any{"status": tt.status, "error": map[string]string{"message": tt.message}})
			assertBody(t, do(t, newMux(f, NewWaker(), testTiming()), http.MethodPost, "/v1/workers/"+workerID+"/tasks/"+taskID+"/result", string(body)), http.StatusNoContent, "")
			if len(f.completed) != 1 {
				t.Fatalf("completed = %+v", f.completed)
			}
			got := f.completed[0].ErrorMessage
			if got != tt.want || len(got) > maxErrorMessageBytes || !utf8.ValidString(got) {
				t.Errorf("stored message has %d bytes (valid UTF-8: %v), want %d bytes", len(got), utf8.ValidString(got), len(tt.want))
			}
		})
	}
}
