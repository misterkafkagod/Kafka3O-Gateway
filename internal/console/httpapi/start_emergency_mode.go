package httpapi

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/misterkafkagod/Kafka3O-Gateway/internal/authorization"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/emergency"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/identity"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/session"
)

type startEmergencyModeBody struct {
	Reason   string `json:"reason"`
	Password string `json:"password"`
}

type emergencyModeResponse struct {
	ClusterID string `json:"clusterId"`
	Reason    string `json:"reason"`
	ExpiresAt string `json:"expiresAt"`
}

// startEmergencyMode enables a 30-minute Production emergency mode for this session on one cluster after the ADMIN
// confirms their password again. A wrong password is 403, never 401, so the browser keeps its signed-in session.
func (a *SessionAPI) startEmergencyMode(w http.ResponseWriter, r *http.Request) {
	principal, token, binding, ok := a.authorizeSession(w, r, session.AccessNormal, true)
	if !ok {
		return
	}
	var body startEmergencyModeBody
	if err := readJSON(w, r, &body); err != nil {
		a.writeRequestError(w, err)
		return
	}
	cluster, role, ok := a.emergencyCluster(w, r, token, binding)
	if !ok {
		return
	}
	method := emergency.MethodPassword
	if principal.Source == session.SourceCognito {
		method = emergency.MethodCognito
	}
	deny := func(status int, code, title string) {
		operationID, err := identity.NewOperationID(a.emergencyRandom)
		if err == nil {
			err = a.emergencyModes.RecordEmergencyDenial(r.Context(), emergency.Denial{
				ClusterID: cluster.ID, Environment: string(cluster.Environment), ActorID: principal.AccountID, Source: string(principal.Source),
				Method: method, Reason: auditableReason(body.Reason), Code: code, OperationID: operationID, At: a.emergencyNow(),
			})
		}
		if err != nil {
			a.writeUnavailable(w, "emergency_denial_audit", err)
			return
		}
		a.writeProblem(w, status, code, title)
	}
	switch {
	case cluster.Environment != authorization.EnvironmentProduction:
		a.writeProblem(w, http.StatusConflict, "not_production", "Emergency mode applies only to Production clusters")
		return
	case role != authorization.RoleAdmin:
		deny(http.StatusForbidden, "production_admin_required", "Only an ADMIN of this cluster can enable emergency mode")
		return
	case !emergency.ValidReason(body.Reason):
		a.writeProblem(w, http.StatusBadRequest, "invalid_change_reason", "Invalid change reason")
		return
	case principal.Source == session.SourceCognito:
		a.writeProblem(w, http.StatusBadRequest, "cognito_reauthentication_required", "Confirm your identity with Cognito")
		return
	}
	active, err := a.emergencyModes.ActiveEmergencyModes(r.Context(), principal.SessionID, a.emergencyNow())
	if err != nil {
		a.writeUnavailable(w, "emergency_modes", err)
		return
	}
	for _, mode := range active {
		if mode.ClusterID == cluster.ID {
			a.writeProblem(w, http.StatusConflict, "emergency_mode_active", "Emergency mode is already on for this cluster")
			return
		}
	}
	client, err := clientAddress(r)
	if err != nil {
		a.writeUnavailable(w, "client_address", err)
		return
	}
	account, err := a.reauthenticate.Execute(r.Context(), principal.Username, body.Password, client)
	switch {
	case errors.Is(err, identity.ErrAuthenticationThrottled):
		w.Header().Set("Retry-After", "900")
		a.writeProblem(w, http.StatusTooManyRequests, "authentication_throttled", "Authentication temporarily unavailable")
		return
	case errors.Is(err, identity.ErrAuthenticationFailed), err == nil && account.ID != principal.AccountID:
		deny(http.StatusForbidden, "authentication_failed", "The password is incorrect")
		return
	case err != nil:
		a.writeUnavailable(w, "emergency_reauthentication", err)
		return
	}
	a.enableEmergencyMode(w, r, principal, cluster.ID, body.Reason, method)
}

// enableEmergencyMode stores a mode whose identity confirmation has succeeded and writes the response.
func (a *SessionAPI) enableEmergencyMode(w http.ResponseWriter, r *http.Request, principal session.Principal, clusterID, reason string,
	method emergency.Method) {
	ids := make([]string, 3)
	for i := range ids {
		id, err := identity.NewOperationID(a.emergencyRandom)
		if err != nil {
			a.writeUnavailable(w, "emergency_mode_id", err)
			return
		}
		ids[i] = id
	}
	now := a.emergencyNow().UTC()
	mode := emergency.Mode{ID: ids[0], SessionID: principal.SessionID, ClusterID: clusterID, Reason: reason, Method: method,
		StartedAt: now, ExpiresAt: now.Add(emergency.Lifetime)}
	err := a.emergencyModes.EnableEmergencyMode(r.Context(), emergency.Start{Mode: mode, ActorID: principal.AccountID,
		Source: string(principal.Source), OperationID: ids[1], EventID: ids[2]})
	switch {
	case errors.Is(err, emergency.ErrActive):
		a.writeProblem(w, http.StatusConflict, "emergency_mode_active", "Emergency mode is already on for this cluster")
		return
	case errors.Is(err, emergency.ErrSessionEnded):
		clearCookies(w)
		a.writeProblem(w, http.StatusUnauthorized, "unauthorized", "Authentication required")
		return
	case err != nil:
		a.logger.Error("Console emergency mode unavailable", "cluster", clusterID, "error_type", fmt.Sprintf("%T", err))
		a.writeProblem(w, http.StatusServiceUnavailable, "emergency_mode_unavailable", "Emergency mode is unavailable")
		return
	}
	a.writeJSON(w, http.StatusCreated, "application/json", emergencyModeResponse{ClusterID: clusterID, Reason: reason,
		ExpiresAt: mode.ExpiresAt.Format("2006-01-02T15:04:05.000Z07:00")})
}

// auditableReason keeps a refused request's reason in the audit only when it is a valid change reason.
func auditableReason(reason string) string {
	if emergency.ValidReason(reason) {
		return reason
	}
	return ""
}
