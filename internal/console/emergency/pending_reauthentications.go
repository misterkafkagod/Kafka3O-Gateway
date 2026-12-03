package emergency

import (
	"sync"
	"time"
)

// maxPendingReauthentications bounds memory use; it matches the Cognito attempt limit.
const maxPendingReauthentications = 1000

// Reauthentication is a Cognito sign-in started to enable emergency mode (F72-B3). It belongs to one Console session
// and cluster, carries the reason given before leaving for Cognito, and lives as long as its Cognito attempt.
type Reauthentication struct {
	OperationID string
	SessionID   string
	ClusterID   string
	Reason      string
	StartedAt   time.Time
	ExpiresAt   time.Time
}

// PendingReauthentications holds started re-authentications in memory, keyed by their Cognito attempt. A Console
// restart forgets them, and the user simply starts again; each one can be taken once.
type PendingReauthentications struct {
	mu      sync.Mutex
	pending map[string]Reauthentication
}

// Add remembers a started re-authentication; it refuses one that is invalid or when too many are pending.
func (p *PendingReauthentications) Add(attempt Reauthentication) error {
	if attempt.OperationID == "" || attempt.SessionID == "" || attempt.ClusterID == "" || !ValidReason(attempt.Reason) ||
		attempt.StartedAt.IsZero() || !attempt.StartedAt.Before(attempt.ExpiresAt) {
		return ErrInvalid
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pending == nil {
		p.pending = make(map[string]Reauthentication)
	}
	for id, existing := range p.pending {
		if !attempt.StartedAt.Before(existing.ExpiresAt) {
			delete(p.pending, id)
		}
	}
	if len(p.pending) >= maxPendingReauthentications {
		return ErrInvalid
	}
	p.pending[attempt.OperationID] = attempt
	return nil
}

// Take removes and returns the re-authentication started with the Cognito attempt, if it is still current.
func (p *PendingReauthentications) Take(operationID string, at time.Time) (Reauthentication, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	attempt, ok := p.pending[operationID]
	delete(p.pending, operationID)
	if !ok || !at.Before(attempt.ExpiresAt) {
		return Reauthentication{}, false
	}
	return attempt, true
}
