package cognito

import (
	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

func (e *CodeExchanger) BrowserAuthorizationURL(start AuthorizationStart) (string, error) {
	return e.browserAuthorizationURL(start)
}

// BrowserReauthenticationURL is BrowserAuthorizationURL with prompt=login, so Cognito asks for the credentials again
// even while its own session is still active; emergency mode uses it to confirm a Cognito user's identity (F72).
func (e *CodeExchanger) BrowserReauthenticationURL(start AuthorizationStart) (string, error) {
	return e.browserAuthorizationURL(start, oauth2.SetAuthURLParam("prompt", "login"))
}

func (e *CodeExchanger) browserAuthorizationURL(start AuthorizationStart, extra ...oauth2.AuthCodeOption) (string, error) {
	if e == nil || e.verifier == nil {
		return "", ErrInvalidAttempt
	}
	if _, err := e.attempts.validateBrowserAuthorization(start); err != nil {
		return "", err
	}
	config := e.oauth
	config.Endpoint.AuthURL = e.verifier.config.AuthorizationURL
	config.Scopes = []string{oidc.ScopeOpenID}
	options := append([]oauth2.AuthCodeOption{
		oauth2.SetAuthURLParam("nonce", start.Nonce),
		oauth2.SetAuthURLParam("code_challenge", start.CodeChallenge),
		oauth2.SetAuthURLParam("code_challenge_method", "S256"),
	}, extra...)
	return config.AuthCodeURL(start.State, options...), nil
}
