package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/emergency"
)

// SessionCognitoIdentity returns the Cognito issuer and subject a session was signed in with. A session that was not
// created by Cognito sign-in reports emergency.ErrSessionEnded, so it can never be confirmed again through Cognito.
func (d *Database) SessionCognitoIdentity(ctx context.Context, sessionID string) (string, string, error) {
	var issuer, subject string
	err := d.db.QueryRowContext(ctx, `SELECT cognito_identities.issuer, cognito_identities.subject
FROM cognito_session_credentials
JOIN cognito_identities ON cognito_identities.identity_id = cognito_session_credentials.identity_id
JOIN console_sessions ON console_sessions.id = cognito_session_credentials.session_id
WHERE cognito_session_credentials.session_id = ? AND console_sessions.revoked_at_ns IS NULL`, sessionID).Scan(&issuer, &subject)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", emergency.ErrSessionEnded
	}
	if err != nil {
		return "", "", fmt.Errorf("read session Cognito identity: %w", err)
	}
	return issuer, subject, nil
}
