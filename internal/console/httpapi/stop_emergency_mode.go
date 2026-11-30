package httpapi

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/emergency"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/identity"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/session"
)

// stopEmergencyMode ends this session's active emergency mode on the cluster at once. Ending needs no role, so a
// user who lost ADMIN can still end a mode the server already no longer honors.
func (a *SessionAPI) stopEmergencyMode(w http.ResponseWriter, r *http.Request) {
	principal, _, _, ok := a.authorizeSession(w, r, session.AccessNormal, true)
	if !ok {
		return
	}
	if r.ContentLength > 0 {
		a.writeRequestError(w, errInvalidRequest)
		return
	}
	ids := make([]string, 2)
	for i := range ids {
		id, err := identity.NewOperationID(a.emergencyRandom)
		if err != nil {
			a.writeUnavailable(w, "emergency_mode_id", err)
			return
		}
		ids[i] = id
	}
	clusterID := r.PathValue("clusterID")
	err := a.emergencyModes.EndEmergencyMode(r.Context(), emergency.End{SessionID: principal.SessionID, ClusterID: clusterID,
		ActorID: principal.AccountID, Source: string(principal.Source), OperationID: ids[0], EventID: ids[1], At: a.emergencyNow()})
	switch {
	case errors.Is(err, emergency.ErrInactive), errors.Is(err, emergency.ErrInvalid):
		a.writeProblem(w, http.StatusNotFound, "emergency_mode_inactive", "Emergency mode is not on for this cluster")
	case err != nil:
		a.logger.Error("Console emergency mode unavailable", "cluster", clusterID, "error_type", fmt.Sprintf("%T", err))
		a.writeProblem(w, http.StatusServiceUnavailable, "emergency_mode_unavailable", "Emergency mode is unavailable")
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}
