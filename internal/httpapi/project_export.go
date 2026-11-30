package httpapi

import (
	"context"
	"net/http"

	"bog/internal/streampolicy"
)

type projectExportAccessKey struct{}

type projectExportAccess struct {
	policy    *streampolicy.Engine
	admission streampolicy.ExportAdmission
}

func projectExportAccessFor(ctx context.Context) projectExportAccess {
	access, _ := ctx.Value(projectExportAccessKey{}).(projectExportAccess)
	return access
}

func authorizeExportPublication(w http.ResponseWriter, r *http.Request) bool {
	access := projectExportAccessFor(r.Context())
	if access.policy != nil && access.policy.AuthorizeExportPublication(access.admission) == nil {
		w.Header().Set("Cache-Control", "no-store")
		return true
	}
	projectError(w, r, "forbidden", http.StatusForbidden)
	return false
}
