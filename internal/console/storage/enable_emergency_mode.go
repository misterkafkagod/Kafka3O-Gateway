package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/misterkafkagod/Kafka3O-Gateway/internal/authorization"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/emergency"
)

// EnableEmergencyMode stores an emergency mode and its audit event in one transaction. It refuses a session that
// has ended and a second active mode for the same session and cluster; the caller has already checked the role,
// the Production classification and the identity confirmation.
func (d *Database) EnableEmergencyMode(ctx context.Context, start emergency.Start) (result error) {
	mode := start.Mode
	source, err := emergencyAuditSource(start.Source)
	if err != nil || !emergency.ValidMode(mode) || start.ActorID == "" || start.OperationID == "" || start.EventID == "" {
		return emergency.ErrInvalid
	}
	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin emergency mode: %w", err)
	}
	defer func() {
		if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			result = errors.Join(result, fmt.Errorf("roll back emergency mode: %w", err))
		}
	}()
	at := mode.StartedAt.UTC().UnixNano()
	var live int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM console_sessions
WHERE id = ? AND revoked_at_ns IS NULL AND idle_expires_at_ns > ? AND absolute_expires_at_ns > ?`, mode.SessionID, at, at).Scan(&live); err != nil {
		return fmt.Errorf("inspect emergency mode session: %w", err)
	}
	if live == 0 {
		return emergency.ErrSessionEnded
	}
	var active int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM emergency_modes
WHERE session_id = ? AND cluster_id = ? AND ended_at_ns IS NULL AND expires_at_ns > ?`, mode.SessionID, mode.ClusterID, at).Scan(&active); err != nil {
		return fmt.Errorf("inspect active emergency modes: %w", err)
	}
	if active > 0 {
		return emergency.ErrActive
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO emergency_modes
(id, session_id, cluster_id, reason, method, started_at_ns, expires_at_ns) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		mode.ID, mode.SessionID, mode.ClusterID, mode.Reason, mode.Method, at, mode.ExpiresAt.UTC().UnixNano()); err != nil {
		return fmt.Errorf("store emergency mode: %w", err)
	}
	if err := insertAuditEvent(ctx, tx, AuditEvent{
		EventID: start.EventID, OperationID: start.OperationID, OccurredAt: mode.StartedAt, ActorID: start.ActorID, Source: source,
		ClusterID: mode.ClusterID, Environment: string(authorization.EnvironmentProduction), Action: "console.emergency.enable",
		ResourceKind: "emergency_mode", ResourceID: string(mode.Method) + "/" + mode.ID, Decision: "allowed",
		Outcome: AuditSucceeded, Reason: mode.Reason,
	}); err != nil {
		return fmt.Errorf("record emergency mode: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit emergency mode: %w", err)
	}
	return nil
}
