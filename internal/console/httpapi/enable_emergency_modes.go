package httpapi

import (
	"context"
	"io"
	"time"

	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/emergency"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/identity"
)

// EmergencyModeStore persists Production emergency modes and audits them.
type EmergencyModeStore interface {
	EnableEmergencyMode(ctx context.Context, start emergency.Start) error
	EndEmergencyMode(ctx context.Context, end emergency.End) error
	ActiveEmergencyModes(ctx context.Context, sessionID string, at time.Time) ([]emergency.Mode, error)
	RecordEmergencyDenial(ctx context.Context, denial emergency.Denial) error
	// SessionCognitoIdentity is the Cognito issuer and subject a session signed in with.
	SessionCognitoIdentity(ctx context.Context, sessionID string) (string, string, error)
}

// EnableEmergencyModes mounts the Production emergency mode routes and adds each cluster's active mode to the
// cluster list. reauthenticate confirms a local account's password; call it after EnableGatewayForwarding.
func (a *SessionAPI) EnableEmergencyModes(modes EmergencyModeStore, reauthenticate identity.AuthenticateLocal, random io.Reader,
	now func() time.Time) error {
	if a == nil || modes == nil || reauthenticate == nil || random == nil || now == nil || a.activeClusters == nil ||
		a.emergencyModes != nil {
		return ErrInvalidAPIConfig
	}
	a.emergencyModes, a.reauthenticate, a.emergencyRandom, a.emergencyNow = modes, reauthenticate, random, now
	a.mux.HandleFunc("POST /api/clusters/{clusterID}/emergency", a.startEmergencyMode)
	a.mux.HandleFunc("DELETE /api/clusters/{clusterID}/emergency", a.stopEmergencyMode)
	a.mux.HandleFunc("POST /api/clusters/{clusterID}/emergency/cognito/start", a.startEmergencyCognito)
	a.mux.HandleFunc("POST /api/clusters/{clusterID}/emergency/cognito/callback", a.completeEmergencyCognito)
	return nil
}
