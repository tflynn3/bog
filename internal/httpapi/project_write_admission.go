package httpapi

import "net/http"

// ProjectWriteAdmission is a project's shared write gate. A successful
// TryAcquire must be paired with one Release. Refusals are counted by the gate.
type ProjectWriteAdmission interface {
	TryAcquire() bool
	Release()
}

func projectWriteLimitReached(w http.ResponseWriter, r *http.Request) {
	closeProjectConnectionForUnreadBody(w, r)
	w.Header().Set("Content-Type", "application/problem+json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusTooManyRequests)
	if _, err := w.Write([]byte("{\"type\":\"about:blank\",\"status\":429,\"detail\":\"Project write limit reached.\"}\n")); err != nil {
		panic(http.ErrAbortHandler)
	}
}
