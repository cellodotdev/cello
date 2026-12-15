package pipelines

import (
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/cellodotdev/cello/internal/platform/httpx"
)

const (
	defaultTaskLimit = 100
	maxTaskLimit     = 500
)

// taskCursor is the position after which the next page of a run's tasks starts; taskPosition reads it back.
type taskCursor struct {
	StageIndex int `json:"s"`
	BatchIndex int `json:"b"`
}

type runTaskError struct {
	Message string `json:"message"`
}

// runTaskView is a task of a run as the list shows it: no input and no output.
type runTaskView struct {
	ID         string        `json:"id"`
	Name       string        `json:"name"`
	StageIndex int           `json:"stageIndex"`
	BatchIndex int           `json:"batchIndex"`
	State      string        `json:"state"`
	Attempt    int           `json:"attempt"`
	WorkerID   string        `json:"workerId,omitempty"`
	AssignedAt *time.Time    `json:"assignedAt,omitempty"`
	FinishedAt *time.Time    `json:"finishedAt,omitempty"`
	Error      *runTaskError `json:"error,omitempty"`
}

type runTasksResponse struct {
	Tasks      []runTaskView `json:"tasks"`
	NextCursor string        `json:"nextCursor,omitempty"` // only when later tasks exist
}

// parseRunTaskFilter reads the query of GET /v1/runs/{runId}/tasks. problem is the text of the 400 answer.
func parseRunTaskFilter(q url.Values) (f RunTaskFilter, problem string) {
	f = RunTaskFilter{Limit: defaultTaskLimit}
	if raw := q.Get("stageIndex"); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 32) // the column is a 32-bit integer
		if err != nil || n < 0 {
			return RunTaskFilter{}, "stageIndex must be a non-negative integer"
		}
		stage := int(n)
		f.StageIndex = &stage
	}
	switch state := q.Get("state"); state {
	case "":
	case "queued", "assigned", "succeeded", "failed", "cancelled":
		f.State = state
	default:
		return RunTaskFilter{}, "state must be queued, assigned, succeeded, failed or cancelled"
	}
	if raw := q.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > maxTaskLimit {
			return RunTaskFilter{}, "limit must be an integer between 1 and 500"
		}
		f.Limit = n
	}
	if raw := q.Get("cursor"); raw != "" {
		pos, err := taskPosition(raw)
		if err != nil {
			return RunTaskFilter{}, "cursor is not valid"
		}
		f.After = &pos
	}
	return f, ""
}

func newRunTaskView(t RunTask) runTaskView {
	v := runTaskView{
		ID: t.ID, Name: t.Name, StageIndex: t.StageIndex, BatchIndex: t.BatchIndex, State: t.State, Attempt: t.Attempt,
		WorkerID: t.WorkerID, AssignedAt: t.AssignedAt, FinishedAt: t.FinishedAt,
	}
	if t.ErrorMessage != "" {
		v.Error = &runTaskError{Message: t.ErrorMessage}
	}
	return v
}

func listRunTasksHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		filter, problem := parseRunTaskFilter(r.URL.Query())
		if problem != "" {
			writeError(w, http.StatusBadRequest, "invalid_request", problem)
			return
		}
		run, ok := d.permittedRun(w, r)
		if !ok {
			return
		}
		tasks, more, err := d.TaskReader.ListRunTasks(ctx, run.ID, filter)
		if err != nil {
			d.serverError(ctx, w, "list run tasks failed", err)
			return
		}
		out := runTasksResponse{Tasks: make([]runTaskView, 0, len(tasks))}
		for _, t := range tasks {
			out.Tasks = append(out.Tasks, newRunTaskView(t))
		}
		if more && len(tasks) > 0 {
			last := tasks[len(tasks)-1]
			out.NextCursor = encodeCursor(taskCursor{StageIndex: last.StageIndex, BatchIndex: last.BatchIndex})
		}
		httpx.WriteJSON(w, http.StatusOK, out)
	}
}
