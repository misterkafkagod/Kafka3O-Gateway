package httpapi

import (
	"errors"
	"net/http"

	"github.com/misterkafkagod/Kafka3O-Gateway/internal/authorization"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/identity"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/session"
)

// emergencyCluster finds the active cluster named by the path and the session's current role on it. A cluster the
// session cannot read is reported as unknown, like the Gateway forwarding routes do.
func (a *SessionAPI) emergencyCluster(w http.ResponseWriter, r *http.Request, token string, binding [32]byte) (
	identity.RegisteredClusterSummary, authorization.Role, bool) {
	clusterID := r.PathValue("clusterID")
	clusters, err := a.activeClusters.ListActiveClusters(r.Context())
	if err != nil {
		a.writeProblem(w, http.StatusServiceUnavailable, "authorization_unavailable", "Authorization is unavailable")
		return identity.RegisteredClusterSummary{}, authorization.RoleNone, false
	}
	for _, cluster := range clusters {
		if cluster.ID != clusterID {
			continue
		}
		grants, err := a.resolveClusterGrants(r.Context(), token, binding, cluster.ID)
		if errors.Is(err, session.ErrInvalidSession) {
			clearCookies(w)
			a.writeProblem(w, http.StatusUnauthorized, "unauthorized", "Authentication required")
			return identity.RegisteredClusterSummary{}, authorization.RoleNone, false
		}
		var role authorization.Role
		if err == nil {
			role, err = authorization.ResolveRole(grants, cluster.ID)
		}
		if err != nil {
			a.writeProblem(w, http.StatusServiceUnavailable, "authorization_unavailable", "Authorization is unavailable")
			return identity.RegisteredClusterSummary{}, authorization.RoleNone, false
		}
		if role == authorization.RoleNone {
			break
		}
		return cluster, role, true
	}
	a.writeProblem(w, http.StatusNotFound, "cluster_not_found", "Cluster is not registered")
	return identity.RegisteredClusterSummary{}, authorization.RoleNone, false
}
