package storage

import (
	"context"

	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/emergency"
)

// RecordEmergencyDenial audits a refused attempt to enable an emergency mode.
func (d *Database) RecordEmergencyDenial(ctx context.Context, denial emergency.Denial) error {
	source, err := emergencyAuditSource(denial.Source)
	if err != nil || denial.ActorID == "" || denial.OperationID == "" || denial.Code == "" || denial.At.IsZero() {
		return emergency.ErrInvalid
	}
	return d.AppendAuditEvent(ctx, AuditEvent{
		EventID: denial.OperationID, OperationID: denial.OperationID, OccurredAt: denial.At, ActorID: denial.ActorID, Source: source,
		ClusterID: denial.ClusterID, Environment: denial.Environment, Action: "console.emergency.enable", ResourceKind: "emergency_mode",
		ResourceID: string(denial.Method), Decision: "denied:" + denial.Code, Outcome: AuditDenied, Reason: denial.Reason,
	})
}
