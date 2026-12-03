package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/misterkafkagod/Kafka3O-Gateway/internal/authorization"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/identity"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/session"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/storage"
)

const emergencyReason = "Broker disk full"

func grantSubject(grant syntheticGrant) string {
	if grant.subject != "" {
		return grant.subject
	}
	return "synthetic|subject"
}

// authorizeAs plays managed login for a chosen user who entered their credentials authAge ago.
func (p *syntheticCognitoProvider) authorizeAs(t *testing.T, authorizationURL, subject string, authAge time.Duration, groups ...string) (string, string) {
	t.Helper()
	state, code := p.authorize(t, authorizationURL, groups...)
	p.mu.Lock()
	grant := p.codes[code]
	grant.subject, grant.authAge = subject, authAge
	p.codes[code] = grant
	p.mu.Unlock()
	return state, code
}

// newEmergencyCognitoFixture registers a Production "prod" and a Non-production "dev" cluster, maps kafka3o-admins to
// ADMIN and kafka3o-viewers to VIEWER on every cluster, and returns a browser signed in through Cognito as an ADMIN.
func newEmergencyCognitoFixture(t *testing.T) *signInBrowser {
	t.Helper()
	b := newSignInBrowser(t, true)
	ctx := context.Background()
	db := b.f.db
	client := netip.MustParseAddr("192.0.2.30")
	secret := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))
	bootstrap, _ := identity.NewBootstrapLocalAdmin(db, secret, rand.Reader, time.Now)
	authenticate, _ := identity.NewAuthenticateLocal(db, rand.Reader, time.Now)
	change, _ := identity.NewChangeLocalPassword(authenticate, db, rand.Reader, time.Now)
	sessions, _ := session.NewManager(db, rand.Reader, time.Now, session.DefaultIdleLifetime, session.DefaultAbsoluteLifetime)
	if _, err := bootstrap.Execute(ctx, secret, "admin", "initial passphrase"); err != nil {
		t.Fatal(err)
	}
	account, err := authenticate.Execute(ctx, "admin", "initial passphrase", client)
	if err != nil {
		t.Fatal(err)
	}
	if err := change.Execute(ctx, account.ID, "admin", "initial passphrase", "replacement passphrase", client); err != nil {
		t.Fatal(err)
	}
	account, _ = authenticate.Execute(ctx, "admin", "replacement passphrase", client)
	credentials, err := sessions.IssueLocal(ctx, account)
	if err != nil {
		t.Fatal(err)
	}
	admin := identity.LocalAdminActor{AccountID: credentials.Principal.AccountID, SessionID: credentials.Principal.SessionID}
	operationID, _ := identity.NewOperationID(rand.Reader)
	if err := db.SyncRegisteredClusters(ctx, []identity.RegisteredCluster{
		{ID: "dev", Name: "Dev", GatewayURL: "https://127.0.0.1:18081"}, {ID: "prod", Name: "Prod", GatewayURL: "https://127.0.0.1:18082"},
	}, operationID, time.Now()); err != nil {
		t.Fatal(err)
	}
	classify, _ := identity.NewChangeClusterEnvironment(db, rand.Reader, time.Now)
	if _, err := classify.Execute(ctx, admin, "dev", "", authorization.EnvironmentNonProduction, "fixture"); err != nil {
		t.Fatal(err)
	}
	if _, err := classify.Execute(ctx, admin, "prod", "", authorization.EnvironmentProduction, "fixture"); err != nil {
		t.Fatal(err)
	}
	mappings, _ := identity.NewChangeGroupMapping(db, rand.Reader, time.Now)
	issuer := b.f.provider.server.URL + "/pool"
	for group, role := range map[string]authorization.Role{"kafka3o-admins": authorization.RoleAdmin, "kafka3o-viewers": authorization.RoleViewer} {
		if _, err := mappings.Execute(ctx, admin, issuer, group, "", authorization.RoleNone, role); err != nil {
			t.Fatal(err)
		}
	}
	b.signIn(t, "kafka3o-admins")
	return b
}

// startEmergency asks the Console to start a Cognito re-authentication and returns the authorization URL.
func startEmergency(t *testing.T, b *signInBrowser, cluster, reason string) string {
	t.Helper()
	response := b.call(http.MethodPost, "/api/clusters/"+cluster+"/emergency/cognito/start", `{"reason":"`+reason+`"}`, true)
	var body struct {
		AuthorizationURL string `json:"authorizationUrl"`
	}
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &body) != nil || body.AuthorizationURL == "" {
		t.Fatalf("emergency Cognito start status=%d code=%s", response.Code, problemCode(response))
	}
	return body.AuthorizationURL
}

func finishEmergency(b *signInBrowser, cluster string, query url.Values) (int, string) {
	response := b.call(http.MethodPost, "/api/clusters/"+cluster+"/emergency/cognito/callback", callbackBody(query), true)
	return response.Code, response.Body.String()
}

// prodEmergency reports the emergency object /api/clusters returns for prod ("null" when off).
func prodEmergency(t *testing.T, b *signInBrowser) string {
	t.Helper()
	response := b.call(http.MethodGet, "/api/clusters", "", false)
	var body struct {
		Clusters []struct {
			ID        string          `json:"id"`
			Emergency json.RawMessage `json:"emergency"`
		} `json:"clusters"`
	}
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &body) != nil {
		t.Fatalf("cluster list status=%d", response.Code)
	}
	for _, cluster := range body.Clusters {
		if cluster.ID == "prod" {
			return string(cluster.Emergency)
		}
	}
	t.Fatal("prod is not listed")
	return ""
}

func emergencyAudit(t *testing.T, db *storage.Database) map[string]int {
	t.Helper()
	events, err := db.ListAuditEvents(context.Background(), storage.AuditFilter{ClusterID: "prod", Limit: 1000})
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, event := range events {
		if strings.HasPrefix(event.Action, "console.emergency.") {
			counts[event.Action+" "+event.Decision+" "+strings.SplitN(event.ResourceID, "/", 2)[0]+" "+event.Reason]++
		}
	}
	return counts
}

func TestEmergencyModeCognitoReauthenticationEnablesTheMode(t *testing.T) {
	b := newEmergencyCognitoFixture(t)
	sessionBefore := b.cookies[session.CookieName].Value
	csrfBefore := b.cookies[session.CSRFCookieName].Value
	tokenCalls := b.f.provider.tokenCalls.Load()
	authorizationURL := startEmergency(t, b, "prod", emergencyReason)
	if parsed, _ := url.Parse(authorizationURL); parsed.Query().Get("prompt") != "login" {
		t.Fatal("the re-authentication URL does not force Cognito to ask for the credentials again")
	}
	if prodEmergency(t, b) != "null" {
		t.Fatal("emergency mode was enabled before Cognito confirmed the user")
	}
	state, code := b.f.provider.authorize(t, authorizationURL, "kafka3o-admins")
	status, body := finishEmergency(b, "prod", url.Values{"code": {code}, "state": {state}})
	if status != http.StatusCreated || !strings.Contains(body, `"reason":"`+emergencyReason+`"`) || !strings.Contains(body, `"clusterId":"prod"`) {
		t.Fatalf("emergency callback = %d %s", status, body)
	}
	if b.cookies[session.CookieName].Value != sessionBefore || b.cookies[session.CSRFCookieName].Value != csrfBefore {
		t.Fatal("re-authentication replaced the session")
	}
	if b.f.provider.tokenCalls.Load() != tokenCalls+1 {
		t.Fatalf("token calls = %d, want one code exchange", b.f.provider.tokenCalls.Load()-tokenCalls)
	}
	if emergency := prodEmergency(t, b); !strings.Contains(emergency, emergencyReason) {
		t.Fatalf("prod emergency = %s", emergency)
	}
	if response := b.call(http.MethodGet, "/api/session", "", false); response.Code != http.StatusOK ||
		!strings.Contains(response.Body.String(), `"authSource":"cognito"`) {
		t.Fatalf("session after re-authentication = %d %s", response.Code, response.Body.String())
	}
	if audit := emergencyAudit(t, b.f.db); audit["console.emergency.enable allowed cognito "+emergencyReason] != 1 || len(audit) != 1 {
		t.Fatalf("emergency audit = %v", audit)
	}
	// The callback is used once; a second mode cannot be started while one is on.
	if status, _ := finishEmergency(b, "prod", url.Values{"code": {code}, "state": {state}}); status != http.StatusForbidden {
		t.Fatalf("replayed callback status=%d", status)
	}
	if response := b.call(http.MethodPost, "/api/clusters/prod/emergency/cognito/start", `{"reason":"again"}`, true); response.Code != http.StatusConflict ||
		problemCode(response) != "emergency_mode_active" {
		t.Fatalf("second start status=%d code=%s", response.Code, problemCode(response))
	}
}

func TestEmergencyModeCognitoReauthenticationFailsClosed(t *testing.T) {
	b := newEmergencyCognitoFixture(t)
	sessionBefore := b.cookies[session.CookieName].Value
	failures := map[string]func() (int, string){
		"another user": func() (int, string) {
			state, code := b.f.provider.authorizeAs(t, startEmergency(t, b, "prod", emergencyReason), "someone|else", 0, "kafka3o-admins")
			return finishEmergency(b, "prod", url.Values{"code": {code}, "state": {state}})
		},
		"an earlier sign-in": func() (int, string) {
			state, code := b.f.provider.authorizeAs(t, startEmergency(t, b, "prod", emergencyReason), "", time.Minute, "kafka3o-admins")
			return finishEmergency(b, "prod", url.Values{"code": {code}, "state": {state}})
		},
		"canceled at Cognito": func() (int, string) {
			state, _ := b.f.provider.authorize(t, startEmergency(t, b, "prod", emergencyReason))
			return finishEmergency(b, "prod", url.Values{"error": {"access_denied"}, "state": {state}})
		},
		"another cluster": func() (int, string) {
			state, code := b.f.provider.authorize(t, startEmergency(t, b, "prod", emergencyReason), "kafka3o-admins")
			return finishEmergency(b, "dev", url.Values{"code": {code}, "state": {state}})
		},
		"an unknown state": func() (int, string) {
			startEmergency(t, b, "prod", emergencyReason)
			return finishEmergency(b, "prod", url.Values{"code": {"unknown-code"}, "state": {"an-unknown-state-value-that-is-long-enough"}})
		},
	}
	for name, attempt := range failures {
		status, body := attempt()
		if status != http.StatusForbidden || !strings.Contains(body, "reauthentication_failed") {
			t.Fatalf("%s: status=%d body=%s", name, status, body)
		}
		if prodEmergency(t, b) != "null" {
			t.Fatalf("%s: emergency mode was enabled", name)
		}
		if b.cookies[session.CookieName] == nil || b.cookies[session.CookieName].Value != sessionBefore {
			t.Fatalf("%s: the session was replaced or cleared", name)
		}
	}
	audit := emergencyAudit(t, b.f.db)
	if audit["console.emergency.enable denied:reauthentication_failed cognito "+emergencyReason] != 3 || len(audit) != 2 {
		t.Fatalf("emergency audit = %v", audit)
	}
}

func TestEmergencyModeCognitoReauthenticationNeedsAnAdminWithACognitoSession(t *testing.T) {
	b := newEmergencyCognitoFixture(t)
	for _, check := range []struct {
		cluster, body, code string
		status              int
	}{
		{"dev", `{"reason":"` + emergencyReason + `"}`, "not_production", http.StatusConflict},
		{"missing", `{"reason":"` + emergencyReason + `"}`, "cluster_not_found", http.StatusNotFound},
		{"prod", `{"reason":" padded"}`, "invalid_change_reason", http.StatusBadRequest},
	} {
		response := b.call(http.MethodPost, "/api/clusters/"+check.cluster+"/emergency/cognito/start", check.body, true)
		if response.Code != check.status || problemCode(response) != check.code {
			t.Fatalf("%s start = %d %s", check.cluster, response.Code, problemCode(response))
		}
	}
	if response := b.call(http.MethodPost, "/api/clusters/prod/emergency", `{"reason":"`+emergencyReason+`","password":"x"}`, true); response.Code != http.StatusBadRequest ||
		problemCode(response) != "cognito_reauthentication_required" {
		t.Fatalf("password route for a Cognito session = %d %s", response.Code, problemCode(response))
	}
	if response := b.call(http.MethodPost, "/api/clusters/prod/emergency/cognito/start", `{"reason":"`+emergencyReason+`"}`, false); response.Code != http.StatusForbidden ||
		problemCode(response) != "csrf_rejected" {
		t.Fatalf("start without CSRF = %d %s", response.Code, problemCode(response))
	}
	viewer := newSignInBrowser(t, false)
	viewer.f = b.f
	viewer.signIn(t, "kafka3o-viewers")
	if response := viewer.call(http.MethodPost, "/api/clusters/prod/emergency/cognito/start", `{"reason":"`+emergencyReason+`"}`, true); response.Code != http.StatusForbidden ||
		problemCode(response) != "production_admin_required" {
		t.Fatalf("viewer start = %d %s", response.Code, problemCode(response))
	}
}
