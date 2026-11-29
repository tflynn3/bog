package httpapi

import (
	"errors"
	"net/http"

	"bog/internal/store"
)

// ServeQueryRetirement serves the cursor retirement response for a request
// whose route and method have already been checked.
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
