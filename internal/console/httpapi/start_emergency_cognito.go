package httpapi

import (
	"errors"
	"net/http"

	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/cognito"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/emergency"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/session"
)

type startEmergencyCognitoBody struct {
	Reason string `json:"reason"`
}

// startEmergencyCognito begins enabling emergency mode for a Cognito session (F72-B3): after the same checks as the
// password route it starts a Cognito sign-in with prompt=login, remembers it for this session, cluster and reason, and
// returns the URL to send the browser to. Nothing changes until the callback confirms the same Cognito user.
func (a *SessionAPI) startEmergencyCognito(w http.ResponseWriter, r *http.Request) {
	principal, token, binding, ok := a.authorizeSession(w, r, session.AccessNormal, true)
	if !ok {
		return
	}
	var body startEmergencyCognitoBody
	if err := readJSON(w, r, &body); err != nil {
		a.writeRequestError(w, err)
		return
	}
	request, ok := a.newEmergencyRequest(w, r, principal, token, binding)
	if !ok || !a.emergencyAllowed(w, r, principal, request, body.Reason) {
		return
	}
	if principal.Source != session.SourceCognito {
		a.writeProblem(w, http.StatusBadRequest, "password_required", "Confirm your identity with your password")
		return
	}
	services := a.cognito.Load()
	if services == nil {
		a.writeProblem(w, http.StatusServiceUnavailable, "sso_unavailable", "Cognito sign-in is unavailable")
		return
	}
	marker, err := session.ReadBrowserMarkerCookie(r)
	if err != nil {
		a.writeProblem(w, http.StatusConflict, "invalid_browser_marker", "Browser verification failed")
		return
	}
	start, err := services.Attempts.StartBoundAuthorization(r.Context(), marker)
	if errors.Is(err, cognito.ErrAttemptLimit) {
		a.writeProblem(w, http.StatusTooManyRequests, "sign_in_throttled", "Too many sign-in attempts")
		return
	} else if err != nil {
		a.writeUnavailable(w, "cognito_start", err)
		return
	}
	authorizationURL, err := services.Exchanger.BrowserReauthenticationURL(start)
	if err != nil {
		a.writeUnavailable(w, "cognito_authorization_url", err)
		return
	}
	cookie, err := cognito.BrowserAuthorizationCookie(start)
	if err != nil {
		a.writeUnavailable(w, "cognito_attempt_cookie", err)
		return
	}
	if err := a.reauthentications.Add(emergency.Reauthentication{OperationID: start.OperationID, SessionID: principal.SessionID,
		ClusterID: request.cluster.ID, Reason: body.Reason, StartedAt: a.emergencyNow().UTC(), ExpiresAt: start.ExpiresAt}); err != nil {
		a.writeProblem(w, http.StatusTooManyRequests, "sign_in_throttled", "Too many sign-in attempts")
		return
	}
	http.SetCookie(w, cookie)
	a.writeJSON(w, http.StatusOK, "application/json", struct {
		AuthorizationURL string `json:"authorizationUrl"`
	}{AuthorizationURL: authorizationURL})
}
