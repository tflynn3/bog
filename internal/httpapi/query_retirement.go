package httpapi

import (
	"errors"
	"net/http"

	"bog/internal/store"
)

func (a *API) retireQuery(w http.ResponseWriter, r *http.Request) {
	err := a.RetireQueryCapture(r.URL.Query().Get("cursor"))
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, store.ErrInvalidQueryCursor):
		http.Error(w, "invalid cursor", http.StatusBadRequest)
	default:
		http.Error(w, "release failed", http.StatusInternalServerError)
	}
}
