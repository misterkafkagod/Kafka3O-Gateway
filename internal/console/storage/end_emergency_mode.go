package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/misterkafkagod/Kafka3O-Gateway/internal/authorization"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/emergency"
)

// EndEmergencyMode ends the session's active mode on the cluster and audits it in one transaction; it returns
// emergency.ErrInactive when no mode is active.
func (d *Database) EndEmergencyMode(ctx context.Context, end emergency.End) (result error) {
	source, err := emergencyAuditSource(end.Source)
	if err != nil || end.SessionID == "" || end.ClusterID == "" || end.ActorID == "" || end.OperationID == "" ||
		end.EventID == "" || end.At.IsZero() {
		return emergency.ErrInvalid
	}
	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin ending emergency mode: %w", err)
	}
	defer func() {
		if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			result = errors.Join(result, fmt.Errorf("roll back ending emergency mode: %w", err))
		}
	}()
	at := end.At.UTC().UnixNano()
	var id, method, reason string
	err = tx.QueryRowContext(ctx, `SELECT id, method, reason FROM emergency_modes
WHERE session_id = ? AND cluster_id = ? AND ended_at_ns IS NULL AND started_at_ns <= ? AND expires_at_ns > ?`,
		end.SessionID, end.ClusterID, at, at).Scan(&id, &method, &reason)
	if errors.Is(err, sql.ErrNoRows) {
		return emergency.ErrInactive
	}
	if err != nil {
		return fmt.Errorf("find active emergency mode: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "UPDATE emergency_modes SET ended_at_ns = ? WHERE id = ?", at, id); err != nil {
		return fmt.Errorf("end emergency mode: %w", err)
	}
	if err := insertAuditEvent(ctx, tx, AuditEvent{
		EventID: end.EventID, OperationID: end.OperationID, OccurredAt: end.At, ActorID: end.ActorID, Source: source,
		ClusterID: end.ClusterID, Environment: string(authorization.EnvironmentProduction), Action: "console.emergency.end",
		ResourceKind: "emergency_mode", ResourceID: method + "/" + id, Decision: "allowed", Outcome: AuditSucceeded, Reason: reason,
	}); err != nil {
		return fmt.Errorf("record ending emergency mode: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit ending emergency mode: %w", err)
	}
	return nil
}
