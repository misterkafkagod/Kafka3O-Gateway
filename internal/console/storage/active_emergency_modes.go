package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/emergency"
)

const activeEmergencyModesQuery = `SELECT emergency_modes.id, emergency_modes.session_id, cluster_id, reason, method,
    started_at_ns, expires_at_ns
FROM emergency_modes JOIN console_sessions ON console_sessions.id = emergency_modes.session_id
WHERE emergency_modes.session_id = ? AND ended_at_ns IS NULL AND started_at_ns <= ? AND expires_at_ns > ?
  AND console_sessions.revoked_at_ns IS NULL`

// ActiveEmergencyModes lists the session's modes that are active at the given time, at most one per cluster.
// A revoked session's modes are never returned; the caller still validates the session itself.
func (d *Database) ActiveEmergencyModes(ctx context.Context, sessionID string, at time.Time) ([]emergency.Mode, error) {
	ns := at.UTC().UnixNano()
	return d.queryEmergencyModes(ctx, activeEmergencyModesQuery+" ORDER BY cluster_id", sessionID, ns, ns)
}

// ActiveEmergencyMode returns the session's active mode on the cluster at the given time, if any.
func (d *Database) ActiveEmergencyMode(ctx context.Context, sessionID, clusterID string, at time.Time) (emergency.Mode, bool, error) {
	ns := at.UTC().UnixNano()
	modes, err := d.queryEmergencyModes(ctx, activeEmergencyModesQuery+" AND cluster_id = ?", sessionID, ns, ns, clusterID)
	if err != nil || len(modes) == 0 {
		return emergency.Mode{}, false, err
	}
	return modes[0], true, nil
}

func (d *Database) queryEmergencyModes(ctx context.Context, query string, args ...any) ([]emergency.Mode, error) {
	rows, err := d.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read emergency modes: %w", err)
	}
	defer rows.Close()
	var modes []emergency.Mode
	for rows.Next() {
		var mode emergency.Mode
		var started, expires int64
		if err := rows.Scan(&mode.ID, &mode.SessionID, &mode.ClusterID, &mode.Reason, &mode.Method, &started, &expires); err != nil {
			return nil, fmt.Errorf("read emergency mode: %w", err)
		}
		mode.StartedAt, mode.ExpiresAt = time.Unix(0, started).UTC(), time.Unix(0, expires).UTC()
		modes = append(modes, mode)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read emergency modes: %w", err)
	}
	return modes, nil
}
