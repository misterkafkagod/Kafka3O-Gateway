package httpapi

import (
	"net/http"

	"github.com/misterkafkagod/Kafka3O-Gateway/internal/authorization"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/emergency"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/identity"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/session"
)

// emergencyRequest is a request to enable emergency mode on the cluster named by the path, with the session's role on
// it. deny writes an audited refusal.
type emergencyRequest struct {
	cluster identity.RegisteredClusterSummary
	role    authorization.Role
	deny    func(status int, code, title, reason string)
}

// newEmergencyRequest finds the cluster and role for an emergency mode request; it writes the response when it fails.
func (a *SessionAPI) newEmergencyRequest(w http.ResponseWriter, r *http.Request, principal session.Principal, token string,
	binding [32]byte) (emergencyRequest, bool) {
	cluster, role, ok := a.emergencyCluster(w, r, token, binding)
	if !ok {
		return emergencyRequest{}, false
	}
	method := emergency.MethodPassword
	if principal.Source == session.SourceCognito {
		method = emergency.MethodCognito
	}
	deny := func(status int, code, title, reason string) {
		operationID, err := identity.NewOperationID(a.emergencyRandom)
		if err == nil {
			err = a.emergencyModes.RecordEmergencyDenial(r.Context(), emergency.Denial{
				ClusterID: cluster.ID, Environment: string(cluster.Environment), ActorID: principal.AccountID, Source: string(principal.Source),
				Method: method, Reason: auditableReason(reason), Code: code, OperationID: operationID, At: a.emergencyNow(),
			})
		}
		if err != nil {
			a.writeUnavailable(w, "emergency_denial_audit", err)
			return
		}
		a.writeProblem(w, status, code, title)
	}
	return emergencyRequest{cluster: cluster, role: role, deny: deny}, true
}

// allowed checks that the cluster is Production, the session is an ADMIN of it, the reason is valid and no mode is
// already on; it writes the response when one of them fails.
func (a *SessionAPI) emergencyAllowed(w http.ResponseWriter, r *http.Request, principal session.Principal, request emergencyRequest,
	reason string) bool {
	switch {
	case request.cluster.Environment != authorization.EnvironmentProduction:
		a.writeProblem(w, http.StatusConflict, "not_production", "Emergency mode applies only to Production clusters")
		return false
	case request.role != authorization.RoleAdmin:
		request.deny(http.StatusForbidden, "production_admin_required", "Only an ADMIN of this cluster can enable emergency mode", reason)
		return false
	case !emergency.ValidReason(reason):
		a.writeProblem(w, http.StatusBadRequest, "invalid_change_reason", "Invalid change reason")
		return false
	}
	active, err := a.emergencyModes.ActiveEmergencyModes(r.Context(), principal.SessionID, a.emergencyNow())
	if err != nil {
		a.writeUnavailable(w, "emergency_modes", err)
		return false
	}
	for _, mode := range active {
		if mode.ClusterID == request.cluster.ID {
			a.writeProblem(w, http.StatusConflict, "emergency_mode_active", "Emergency mode is already on for this cluster")
			return false
		}
	}
	return true
}
