package workers

import (
	"errors"
	"net/http"

	"github.com/cellodotdev/cello/internal/platform/auditx"
	"github.com/cellodotdev/cello/internal/platform/authn"
	"github.com/cellodotdev/cello/internal/platform/httpx"
)

// ownWorker lets next serve a request on /v1/workers/{workerId}... only for the credential that registered the
// worker (ADR-0014). Ids that name no worker reach next unchanged, so their answers stay what they were.
func ownWorker(d Deps, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		p, ok := authn.PrincipalFrom(r.Context())
		if !ok {
			authn.Unauthenticated(w, "a bearer token is required")
			return
		}
		id := r.PathValue("workerId")
		if !httpx.IsUUID(id) {
			next(w, r)
			return
		}
		session, err := d.Registry.WorkerSession(r.Context(), id)
		switch {
		case errors.Is(err, ErrWorkerNotFound):
			next(w, r)
			return
		case err != nil:
			writeStoreError(w, r, d.Log, err)
			return
		}
		if session.Scope != nil {
			auditx.Annotate(r.Context(), session.Scope.Namespace, session.Scope.Pipeline, "", "")
		}
		// A session from before authentication has no owner: no credential matches it.
		if session.Principal == "" || session.Principal != p.Subject() {
			authn.Forbidden(w, "the credential is not bound to this worker")
			return
		}
		next(w, r)
	}
}
