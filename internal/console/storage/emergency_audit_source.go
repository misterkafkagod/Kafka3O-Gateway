package storage

import "github.com/misterkafkagod/Kafka3O-Gateway/internal/console/emergency"

// emergencyAuditSource maps a session's authentication source; only signed-in users enable emergency modes.
func emergencyAuditSource(source string) (AuditSource, error) {
	switch AuditSource(source) {
	case AuditSourceLocal, AuditSourceCognito:
		return AuditSource(source), nil
	}
	return "", emergency.ErrInvalid
}
