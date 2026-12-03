package httpapi

import (
	"crypto/subtle"
	"errors"
	"net/http"
	"time"

	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/cognito"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/emergency"
	"github.com/misterkafkagod/Kafka3O-Gateway/internal/console/session"
)

// reauthenticationClockSkew allows for Cognito's whole-second auth_time and small clock differences.
const reauthenticationClockSkew = 5 * time.Second

// completeEmergencyCognito finishes a Cognito re-authentication started by startEmergencyCognito. The browser posts
// the callback query it received. Emergency mode is enabled only when the attempt was started by this session for this
// cluster, Cognito signed in the same user, and that sign-in happened after the attempt started (prompt=login). The
// session's own tokens and groups are never replaced. Every failure leaves the session signed in and emergency mode
// off; it is audited as reauthentication_failed.
func (a *SessionAPI) completeEmergencyCognito(w http.ResponseWriter, r *http.Request) {
	principal, token, binding, ok := a.authorizeSession(w, r, session.AccessNormal, true)
	if !ok {
		return
	}
	http.SetCookie(w, cognito.ClearBrowserAuthorizationCookie())
	var body cognitoCallbackBody
	if err := readJSON(w, r, &body); err != nil {
		a.writeRequestError(w, err)
		return
	}
	request, ok := a.newEmergencyRequest(w, r, principal, token, binding)
	if !ok {
		return
	}
	services := a.cognito.Load()
	if services == nil {
		a.writeProblem(w, http.StatusServiceUnavailable, "sso_unavailable", "Cognito sign-in is unavailable")
		return
	}
	if principal.Source != session.SourceCognito {
		a.writeProblem(w, http.StatusBadRequest, "password_required", "Confirm your identity with your password")
		return
	}
	failed := func(reason string) {
		request.deny(http.StatusForbidden, "reauthentication_failed", "Identity could not be confirmed again; emergency mode is off", reason)
	}
	marker, err := session.ReadBrowserMarkerCookie(r)
	if err != nil {
		failed("")
		return
	}
	callback, err := cognito.ParseBrowserCallback(body.Query)
	if err != nil {
		failed("")
		return
	}
	attemptBinding, _ := cognito.ReadBrowserAuthorizationCookie(r)
	attempt, err := services.Attempts.ConsumeBoundAuthorization(r.Context(), callback.State, attemptBinding, marker)
	switch {
	case errors.Is(err, cognito.ErrInvalidAttempt), errors.Is(err, cognito.ErrAttemptUnknown) && !errors.Is(err, cognito.ErrAttemptAudit):
		failed("")
		return
	case err != nil:
		a.writeUnavailable(w, "cognito_attempt", err)
		return
	}
	pending, ok := a.reauthentications.Take(attempt.OperationID, a.emergencyNow())
	if !ok || pending.SessionID != principal.SessionID || pending.ClusterID != request.cluster.ID {
		failed("")
		return
	}
	if callback.Denied {
		failed(pending.Reason)
		return
	}
	exchange, err := services.Exchanger.ExchangeBoundAuthorizationCode(r.Context(), attempt, callback.Code, marker)
	switch {
	case errors.Is(err, cognito.ErrCodeExchangeAudit):
		a.writeUnavailable(w, "cognito_exchange", err)
		return
	case err != nil:
		failed(pending.Reason)
		return
	}
	issuer, subject, err := a.emergencyModes.SessionCognitoIdentity(r.Context(), principal.SessionID)
	switch {
	case errors.Is(err, emergency.ErrSessionEnded):
		clearCookies(w)
		a.writeProblem(w, http.StatusUnauthorized, "unauthorized", "Authentication required")
		return
	case err != nil:
		a.writeUnavailable(w, "session_cognito_identity", err)
		return
	}
	confirmed := exchange.Identity
	if subtle.ConstantTimeCompare([]byte(confirmed.Issuer), []byte(issuer)) != 1 ||
		subtle.ConstantTimeCompare([]byte(confirmed.Subject), []byte(subject)) != 1 ||
		confirmed.AuthTime.IsZero() || confirmed.AuthTime.Before(pending.StartedAt.Add(-reauthenticationClockSkew)) {
		failed(pending.Reason)
		return
	}
	// The role, the classification or another tab may have changed while the user was at Cognito.
	if !a.emergencyAllowed(w, r, principal, request, pending.Reason) {
		return
	}
	a.enableEmergencyMode(w, r, principal, request.cluster.ID, pending.Reason, emergency.MethodCognito)
}
