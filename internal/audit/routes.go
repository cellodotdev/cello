package audit

import (
	"log/slog"
	"net/http"

	"github.com/cellodotdev/cello/internal/platform/authn"
)

// Deps are the collaborators of the audit routes.
type Deps struct {
	Records Lister
	Log     *slog.Logger
}

type route struct {
	pattern string
	handler http.HandlerFunc
}

// routes lists the API routes; http.ServeMux cannot list its patterns, and the contract test compares them
// with the OpenAPI file.
func routes(d Deps) []route {
	return []route{
		{"GET /v1/audit", authn.Require(listHandler(d))},
	}
}

// Routes registers GET /v1/audit on mux.
func Routes(mux *http.ServeMux, d Deps) {
	for _, r := range routes(d) {
		mux.HandleFunc(r.pattern, r.handler)
	}
}
