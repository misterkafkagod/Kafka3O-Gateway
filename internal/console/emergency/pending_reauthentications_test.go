package emergency

import (
	"errors"
	"strconv"
	"testing"
	"time"
)

func TestPendingReauthenticationsAreTakenOnceBeforeTheyExpire(t *testing.T) {
	start := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	attempt := Reauthentication{OperationID: "op-1", SessionID: "session-1", ClusterID: "prod", Reason: "Broker disk full",
		StartedAt: start, ExpiresAt: start.Add(5 * time.Minute)}
	var pending PendingReauthentications
	if err := pending.Add(attempt); err != nil {
		t.Fatal(err)
	}
	if got, ok := pending.Take("op-1", start.Add(time.Minute)); !ok || got != attempt {
		t.Fatalf("Take = %v %v", got, ok)
	}
	if _, ok := pending.Take("op-1", start.Add(time.Minute)); ok {
		t.Fatal("a re-authentication was taken twice")
	}
	if err := pending.Add(attempt); err != nil {
		t.Fatal(err)
	}
	if _, ok := pending.Take("op-1", attempt.ExpiresAt); ok {
		t.Fatal("an expired re-authentication was taken")
	}
	if _, ok := pending.Take("unknown", start); ok {
		t.Fatal("an unknown re-authentication was taken")
	}
}

func TestPendingReauthenticationsRefuseInvalidAndTooMany(t *testing.T) {
	start := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	valid := Reauthentication{OperationID: "op", SessionID: "session", ClusterID: "prod", Reason: "Broker disk full",
		StartedAt: start, ExpiresAt: start.Add(5 * time.Minute)}
	var pending PendingReauthentications
	for name, change := range map[string]func(*Reauthentication){
		"no operation": func(a *Reauthentication) { a.OperationID = "" },
		"no session":   func(a *Reauthentication) { a.SessionID = "" },
		"no cluster":   func(a *Reauthentication) { a.ClusterID = "" },
		"bad reason":   func(a *Reauthentication) { a.Reason = " padded" },
		"no start":     func(a *Reauthentication) { a.StartedAt = time.Time{} },
		"no lifetime":  func(a *Reauthentication) { a.ExpiresAt = a.StartedAt },
	} {
		attempt := valid
		change(&attempt)
		if err := pending.Add(attempt); !errors.Is(err, ErrInvalid) {
			t.Fatalf("%s: Add = %v", name, err)
		}
	}
	for i := range maxPendingReauthentications {
		attempt := valid
		attempt.OperationID = strconv.Itoa(i)
		if err := pending.Add(attempt); err != nil {
			t.Fatal(err)
		}
	}
	if err := pending.Add(valid); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Add past the limit = %v", err)
	}
	// Expired ones are dropped, which makes room again.
	later := valid
	later.StartedAt, later.ExpiresAt = valid.ExpiresAt, valid.ExpiresAt.Add(5*time.Minute)
	if err := pending.Add(later); err != nil {
		t.Fatalf("Add after the others expired = %v", err)
	}
}
