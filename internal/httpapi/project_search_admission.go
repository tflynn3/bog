package httpapi

import "net/http"

type projectSearchAdmissionKey struct{}

func withScopedProjectSearch(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		release, ok := admitScopedProjectSearch(w, r)
		if !ok {
			return
		}
		defer release()
		next(w, r)
	}
}

func admitScopedProjectSearch(w http.ResponseWriter, r *http.Request) (func(), bool) {
	gate, _ := r.Context().Value(projectSearchAdmissionKey{}).(ProjectAdmission)
	if gate == nil {
		return func() {}, true
	}
	return admitProjectSearch(w, r, gate)
}

func (h *projectHandler) admitProjectSearches(w http.ResponseWriter, r *http.Request, projects []string) (func(), bool) {
	gates := make([]ProjectAdmission, 0, len(projects))
	// searchableProjects supplies the authorized projects in ID order.
	for _, id := range projects {
		if gate := h.projects[id].SearchAdmission; gate != nil {
			gates = append(gates, gate)
		}
	}
	return admitProjectSearch(w, r, gates...)
}

// Admit the entire set before the caller starts scanning. Roll back before
// writing a refusal so even a blocked error response holds no project slots.
func admitProjectSearch(w http.ResponseWriter, r *http.Request, gates ...ProjectAdmission) (func(), bool) {
	acquired := gates[:0]
	release := func() {
		for i := len(acquired) - 1; i >= 0; i-- {
			acquired[i].Release()
		}
	}
	for i, gate := range gates {
		if r.Context().Err() != nil {
			break
		}
		if !gate.TryAcquire() {
			release()
			w.Header().Del("Bog-Next-Cursor")
			projectLimitReached(w, r, "search")
			return nil, false
		}
		acquired = gates[:i+1]
	}
	if err := r.Context().Err(); err != nil {
		release()
		writeQueryError(w, err)
		return nil, false
	}
	return release, true
}
