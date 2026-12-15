package pipelines

import (
	"context"
	"net/http"

	"github.com/cellodotdev/cello/internal/platform/httpx"
)

// QueueReader reports the open work and the workers per task name. internal/app adapts the task queue to it.
type QueueReader interface {
	// QueueStats counts the work of one namespace; "" counts all.
	QueueStats(ctx context.Context, namespace string) ([]QueueStat, error)
}

type queueView struct {
	TaskName               string  `json:"taskName"`
	Queued                 int     `json:"queued"`
	Assigned               int     `json:"assigned"`
	OldestQueuedAgeSeconds float64 `json:"oldestQueuedAgeSeconds"` // 0 when no queued task is claimable now
	Workers                int     `json:"workers"`
	Capacity               int     `json:"capacity"`
}

type queuesResponse struct {
	Queues []queueView `json:"queues"`
}

func queuesHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		namespace, ok := principalOf(r).ListNamespace(r.URL.Query().Get("namespace"))
		if !ok {
			httpx.WriteJSON(w, http.StatusOK, queuesResponse{Queues: []queueView{}})
			return
		}
		stats, err := d.Queues.QueueStats(r.Context(), namespace)
		if err != nil {
			d.serverError(r.Context(), w, "list queues failed", err)
			return
		}
		out := queuesResponse{Queues: make([]queueView, 0, len(stats))}
		for _, st := range stats {
			out.Queues = append(out.Queues, queueView{
				TaskName: st.TaskName, Queued: st.Queued, Assigned: st.Assigned,
				OldestQueuedAgeSeconds: st.OldestQueuedAge.Seconds(), Workers: st.Workers, Capacity: st.Capacity,
			})
		}
		httpx.WriteJSON(w, http.StatusOK, out)
	}
}
