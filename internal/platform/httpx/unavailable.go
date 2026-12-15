package httpx

import (
	"net/http"
	"strconv"
)

// UnavailableRetryAfterSeconds is the Retry-After of a 503 unavailable: how long a caller waits while Postgres is down.
const UnavailableRetryAfterSeconds = 5

type errorBody struct {
	Code  string `json:"code"`
	Error string `json:"error"`
}

// WriteServerError answers a request whose server-side work failed: 503 unavailable with Retry-After when the database
// could not be reached (the caller retries), 500 internal otherwise.
func WriteServerError(w http.ResponseWriter, unavailable bool) {
	if unavailable {
		w.Header().Set("Retry-After", strconv.Itoa(UnavailableRetryAfterSeconds))
		WriteJSON(w, http.StatusServiceUnavailable, errorBody{Code: "unavailable", Error: "database unavailable; retry later"})
		return
	}
	WriteJSON(w, http.StatusInternalServerError, errorBody{Code: "internal", Error: "internal error"})
}
