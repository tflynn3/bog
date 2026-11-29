package httpapi

import (
	"errors"
	"net/http"

	"bog/internal/store"
)

// ServeQueryRetirement retires the capture identified by the cursor parameter.
// The caller checks the request method before invoking this handler.
func (a *API) ServeQueryRetirement(w http.ResponseWriter, r *http.Request) {
	err := a.RetireQueryCapture(r.URL.Query().Get("cursor"))
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, store.ErrInvalidQueryCursor):
		http.Error(w, "invalid cursor", http.StatusBadRequest)
	default:
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}
