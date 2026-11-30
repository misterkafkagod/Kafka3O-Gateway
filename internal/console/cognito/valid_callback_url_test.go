package cognito

import (
	"crypto/rand"
	"testing"
	"time"
)

func TestValidCallbackURL(t *testing.T) {
	for _, value := range []string{
		"https://console.example/auth/cognito/callback", "http://localhost:5173/auth/cognito/callback",
		"http://127.0.0.1:5173/auth/cognito/callback", "http://[::1]:5173/auth/cognito/callback",
	} {
		if !validCallbackURL(value) {
			t.Errorf("%q rejected", value)
		}
	}
	for _, value := range []string{
		"", "http://console.example/auth/cognito/callback", "http://10.0.0.5/auth/cognito/callback",
		"http://localhost.example/auth/cognito/callback", "http://localhost:5173/auth/cognito/callback?x=1",
		"http://localhost:5173/auth/cognito/callback#x", "http://user@localhost:5173/auth/cognito/callback",
		"ftp://localhost/auth/cognito/callback", " http://localhost:5173/auth/cognito/callback",
	} {
		if validCallbackURL(value) {
			t.Errorf("%q accepted", value)
		}
	}
}

func TestAttemptManagerAcceptsALoopbackHTTPCallback(t *testing.T) {
	provider := ProviderConfig{
		Issuer: "https://cognito-idp.example/pool", ClientID: "client",
		AuthorizationURL: "https://login.example/oauth2/authorize", TokenURL: "https://login.example/oauth2/token",
		JWKSURL: "https://cognito-idp.example/pool/.well-known/jwks.json",
	}
	key := make([]byte, 32)
	key[0] = 1
	if _, err := NewAttemptManager(protectionFixtureStore{}, rand.Reader, time.Now, key, provider,
		"http://localhost:5173/auth/cognito/callback"); err != nil {
		t.Fatalf("loopback HTTP callback rejected: %v", err)
	}
	if _, err := NewAttemptManager(protectionFixtureStore{}, rand.Reader, time.Now, key, provider,
		"http://console.example/auth/cognito/callback"); err == nil {
		t.Fatal("plain HTTP callback accepted")
	}
}
