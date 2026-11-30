package storage

import (
	"context"
	"crypto/rand"
	"errors"
	"testing"
	"time"

	"github.com/misterkafkagod/Kafka3O-Gateway/internal/authorization"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/delegation"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/emergency"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/identity"
)

func newEmergencyID(t *testing.T) string {
	t.Helper()
	id, err := identity.NewOperationID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func emergencyStart(t *testing.T, sessionID, actorID, cluster string, at time.Time) emergency.Start {
	t.Helper()
	return emergency.Start{
		Mode: emergency.Mode{ID: newEmergencyID(t), SessionID: sessionID, ClusterID: cluster, Reason: "Broker disk full",
			Method: emergency.MethodPassword, StartedAt: at, ExpiresAt: at.Add(emergency.Lifetime)},
		ActorID: actorID, Source: "local", OperationID: newEmergencyID(t), EventID: newEmergencyID(t),
	}
}

func (f delegationFixture) now() time.Time { return time.Unix(0, f.clock.Load()) }

func (f delegationFixture) decide(t *testing.T, sessionID, cluster string) delegation.Decision {
	t.Helper()
	handle := f.mintFor(t, sessionID, cluster, authorization.ActionDeleteTopic)
	decision, err := f.consume.Execute(context.Background(), delegation.ConsumeRequest{Handle: handle, CallerClusterID: cluster,
		Action: authorization.ActionDeleteTopic, Binding: produceBinding(cluster)})
	if err != nil {
		t.Fatal(err)
	}
	return decision
}

func TestEmergencyModeAllowsProductionChangesOnlyWhileActive(t *testing.T) {
	f := newDelegationFixture(t)
	ctx := context.Background()
	account, admin := f.addAccount(t, "prod-admin", "prod-admin", "prod", "ADMIN")
	_, otherSession := f.addAccount(t, "other-admin", "other-admin", "prod", "ADMIN")
	session := admin.Principal.SessionID

	start := emergencyStart(t, session, account.ID, "prod", f.now())
	if err := f.db.EnableEmergencyMode(ctx, start); err != nil {
		t.Fatal(err)
	}
	if err := f.db.EnableEmergencyMode(ctx, emergencyStart(t, session, account.ID, "prod", f.now())); !errors.Is(err, emergency.ErrActive) {
		t.Fatalf("second enable error = %v", err)
	}
	modes, err := f.db.ActiveEmergencyModes(ctx, session, f.now())
	if err != nil || len(modes) != 1 || modes[0].ClusterID != "prod" || modes[0].Reason != "Broker disk full" ||
		!modes[0].ExpiresAt.Equal(start.Mode.ExpiresAt.UTC()) || modes[0].Method != emergency.MethodPassword {
		t.Fatalf("active modes = %+v, %v", modes, err)
	}
	if _, active, err := f.db.ActiveEmergencyMode(ctx, session, "dev", f.now()); err != nil || active {
		t.Fatalf("a mode on prod must not apply to dev: %v %v", active, err)
	}

	if decision := f.decide(t, session, "prod"); !decision.Allowed {
		t.Fatalf("change in emergency mode = %+v", decision)
	}
	if decision := f.decide(t, otherSession.Principal.SessionID, "prod"); decision.Allowed || decision.Denial != authorization.DenialEmergencyRequired {
		t.Fatalf("another session's change = %+v", decision)
	}

	end := emergency.End{SessionID: session, ClusterID: "prod", ActorID: account.ID, Source: "local",
		OperationID: newEmergencyID(t), EventID: newEmergencyID(t), At: f.now()}
	if err := f.db.EndEmergencyMode(ctx, end); err != nil {
		t.Fatal(err)
	}
	end.OperationID, end.EventID = newEmergencyID(t), newEmergencyID(t)
	if err := f.db.EndEmergencyMode(ctx, end); !errors.Is(err, emergency.ErrInactive) {
		t.Fatalf("second end error = %v", err)
	}
	if decision := f.decide(t, session, "prod"); decision.Allowed || decision.Denial != authorization.DenialEmergencyRequired {
		t.Fatalf("change after ending = %+v", decision)
	}

	events, err := f.db.ListAuditEvents(ctx, AuditFilter{ClusterID: "prod", Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	var enabled, ended, allowedDelete bool
	for _, event := range events {
		switch {
		case event.Action == "console.emergency.enable" && event.Outcome == AuditSucceeded:
			enabled = event.Reason == "Broker disk full" && event.ResourceID == "password/"+start.Mode.ID &&
				event.ActorID == account.ID && event.Environment == "PRODUCTION"
		case event.Action == "console.emergency.end":
			ended = event.ResourceID == "password/"+start.Mode.ID && event.Reason == "Broker disk full"
		case event.Action == string(authorization.ActionDeleteTopic) && event.Decision == "allowed":
			allowedDelete = event.Reason == "Broker disk full"
		}
	}
	if !enabled || !ended || !allowedDelete {
		t.Fatalf("audit: enabled %v, ended %v, change carries the reason %v: %+v", enabled, ended, allowedDelete, events)
	}
}

func TestEmergencyModeExpiresAfterExactlyThirtyMinutes(t *testing.T) {
	f := newDelegationFixture(t)
	ctx := context.Background()
	account, admin := f.addAccount(t, "prod-admin", "prod-admin", "prod", "ADMIN")
	session := admin.Principal.SessionID
	// Started almost 30 minutes ago, so the session itself stays well within its idle lifetime.
	start := emergencyStart(t, session, account.ID, "prod", f.now().Add(-emergency.Lifetime+time.Second))
	if err := f.db.EnableEmergencyMode(ctx, start); err != nil {
		t.Fatal(err)
	}
	if decision := f.decide(t, session, "prod"); !decision.Allowed {
		t.Fatalf("change one second before expiry = %+v", decision)
	}
	f.clock.Add(int64(time.Second))
	if decision := f.decide(t, session, "prod"); decision.Allowed || decision.Denial != authorization.DenialEmergencyRequired {
		t.Fatalf("change at expiry = %+v", decision)
	}
	if modes, err := f.db.ActiveEmergencyModes(ctx, session, f.now()); err != nil || len(modes) != 0 {
		t.Fatalf("expired modes listed: %+v %v", modes, err)
	}
	// Once expired, a new mode can be enabled (with a new reason and confirmation, checked by the caller).
	if err := f.db.EnableEmergencyMode(ctx, emergencyStart(t, session, account.ID, "prod", f.now())); err != nil {
		t.Fatalf("enable after expiry: %v", err)
	}
}

func TestEmergencyModeNeedsALiveSession(t *testing.T) {
	f := newDelegationFixture(t)
	ctx := context.Background()
	account, admin := f.addAccount(t, "prod-admin", "prod-admin", "prod", "ADMIN")
	session := admin.Principal.SessionID
	if err := f.db.EnableEmergencyMode(ctx, emergencyStart(t, session, account.ID, "prod", f.now())); err != nil {
		t.Fatal(err)
	}
	if err := f.manager.Revoke(ctx, admin.Token); err != nil {
		t.Fatal(err)
	}
	if modes, err := f.db.ActiveEmergencyModes(ctx, session, f.now()); err != nil || len(modes) != 0 {
		t.Fatalf("a revoked session's modes = %+v %v", modes, err)
	}
	if err := f.db.EnableEmergencyMode(ctx, emergencyStart(t, session, account.ID, "other", f.now())); !errors.Is(err, emergency.ErrSessionEnded) {
		t.Fatalf("enable for a revoked session error = %v", err)
	}
	invalid := emergencyStart(t, session, account.ID, "prod", f.now())
	invalid.Mode.ExpiresAt = invalid.Mode.ExpiresAt.Add(time.Minute)
	if err := f.db.EnableEmergencyMode(ctx, invalid); !errors.Is(err, emergency.ErrInvalid) {
		t.Fatalf("a mode longer than 30 minutes error = %v", err)
	}
}

func TestEmergencyDenialIsAudited(t *testing.T) {
	f := newDelegationFixture(t)
	ctx := context.Background()
	account, _ := f.addAccount(t, "prod-admin", "prod-admin", "prod", "ADMIN")
	denial := emergency.Denial{ClusterID: "prod", Environment: "PRODUCTION", ActorID: account.ID, Source: "local",
		Method: emergency.MethodPassword, Reason: "Broker disk full", Code: "authentication_failed", OperationID: newEmergencyID(t), At: f.now()}
	if err := f.db.RecordEmergencyDenial(ctx, denial); err != nil {
		t.Fatal(err)
	}
	events, err := f.db.ListAuditEvents(ctx, AuditFilter{ClusterID: "prod", Action: "console.emergency.enable", Limit: 10})
	if err != nil || len(events) != 1 || events[0].Decision != "denied:authentication_failed" || events[0].Outcome != AuditDenied ||
		events[0].ResourceID != "password" || events[0].Reason != "Broker disk full" {
		t.Fatalf("denial audit = %+v, %v", events, err)
	}
	denial.Source = "anonymous"
	if err := f.db.RecordEmergencyDenial(ctx, denial); !errors.Is(err, emergency.ErrInvalid) {
		t.Fatalf("anonymous denial error = %v", err)
	}
}
