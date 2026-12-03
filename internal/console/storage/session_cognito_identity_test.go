package storage

import (
	"context"
	"errors"
	"testing"

	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/emergency"
)

// A Cognito session's identity is covered end to end by cmd/console's emergency Cognito tests.
func TestSessionCognitoIdentityIsOnlyForCognitoSessions(t *testing.T) {
	f := newDelegationFixture(t)
	_, local := f.addAccount(t, "prod-admin", "prod-admin", "prod", "ADMIN")
	for _, sessionID := range []string{local.Principal.SessionID, "no-such-session"} {
		if _, _, err := f.db.SessionCognitoIdentity(context.Background(), sessionID); !errors.Is(err, emergency.ErrSessionEnded) {
			t.Fatalf("session %q identity error = %v", sessionID, err)
		}
	}
}
