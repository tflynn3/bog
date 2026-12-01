package httpapi

import (
	"fmt"
	"net/http"
)

// ProjectAdmission is a project's gate for one kind of operation. A successful
// TryAcquire must be paired with one Release. Refusals are counted by the gate.
type ProjectAdmission interface {
	TryAcquire() bool
	Release()
}

type ProjectWriteAdmission = ProjectAdmission

func projectLimitReached(w http.ResponseWriter, r *http.Request, operation string) {
	closeProjectConnectionForUnreadBody(w, r)
	w.Header().Set("Content-Type", "application/problem+json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusTooManyRequests)
	if _, err := fmt.Fprintf(w, "{\"type\":\"about:blank\",\"status\":429,\"detail\":\"Project %s limit reached.\"}\n", operation); err != nil {
		panic(http.ErrAbortHandler)
	}
}
