// Package emergency holds Production emergency mode: an ADMIN's time-bound permission, for one Console session
// and one cluster, to change Production after giving a reason and confirming their identity again (F72).
package emergency

import (
	"errors"
	"time"
)

// Lifetime is fixed: a mode cannot be extended, only enabled again with a new reason and confirmation.
const Lifetime = 30 * time.Minute

// Method is how the ADMIN confirmed their identity when enabling the mode.
type Method string

const (
	MethodPassword Method = "password"
	MethodCognito  Method = "cognito"
)

// Mode is one enabled emergency mode; it is active while it has not ended and now is before ExpiresAt.
type Mode struct {
	ID        string
	SessionID string
	ClusterID string
	Reason    string
	Method    Method
	StartedAt time.Time
	ExpiresAt time.Time
}

// Start enables Mode for the actor; the store writes the mode and its audit event together.
type Start struct {
	Mode        Mode
	ActorID     string
	Source      string
	OperationID string
	EventID     string
}

// End ends the active mode of a session on a cluster.
type End struct {
	SessionID   string
	ClusterID   string
	ActorID     string
	Source      string
	OperationID string
	EventID     string
	At          time.Time
}

// Denial records a refused attempt to enable a mode; Code is the API problem code.
type Denial struct {
	ClusterID   string
	Environment string
	ActorID     string
	Source      string
	Method      Method
	Reason      string
	Code        string
	OperationID string
	At          time.Time
}

var (
	ErrInvalid  = errors.New("invalid emergency mode request")
	ErrActive   = errors.New("emergency mode is already active for this session and cluster")
	ErrInactive = errors.New("no emergency mode is active for this session and cluster")
	// ErrSessionEnded means the session ended before the mode could be enabled.
	ErrSessionEnded = errors.New("the Console session has ended")
)
