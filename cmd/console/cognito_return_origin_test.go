package main

import (
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestCognitoReturnOriginDefaultsToTheConsoleOrigin(t *testing.T) {
	got, err := cognitoReturnOrigin(func(string) string { return "" }, cognitoTestOrigin)
	if err != nil || got != cognitoTestOrigin {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestCognitoReturnOriginAcceptsHTTPSAndLoopbackHTTP(t *testing.T) {
	for value, want := range map[string]string{
		"https://kafka3o.example":      "https://kafka3o.example",
		"https://kafka3o.example:8443": "https://kafka3o.example:8443",
		"http://localhost:5173":        "http://localhost:5173",
		"http://127.0.0.1:5173":        "http://127.0.0.1:5173",
		"http://[::1]:5173":            "http://[::1]:5173",
	} {
		got, err := cognitoReturnOrigin(func(string) string { return value }, cognitoTestOrigin)
		if err != nil || got != want {
			t.Errorf("%q: got %q, %v", value, got, err)
		}
	}
}

func TestCognitoReturnOriginRejectsUnsafeValues(t *testing.T) {
	for _, value := range []string{
		"http://kafka3o.example", "http://10.0.0.5:5173", "http://localhost.example:5173", "ftp://localhost",
		"https://kafka3o.example/", "https://kafka3o.example/app", "https://kafka3o.example?x=1", "https://kafka3o.example#x",
		"https://user@kafka3o.example", " https://kafka3o.example", "localhost:5173", "https://", "//kafka3o.example",
	} {
		if _, err := cognitoReturnOrigin(func(string) string { return value }, cognitoTestOrigin); !errors.Is(err, errInvalidCognitoConfig) {
			t.Errorf("%q accepted: %v", value, err)
		}
	}
}

func TestCognitoConfigUsesThePublicOriginForCallbackAndSignOut(t *testing.T) {
	provider := newSyntheticCognitoProvider(t)
	values := provider.environment()
	values[publicOriginEnv] = "http://localhost:5173"
	config, configured, err := loadCognitoConfig(func(name string) string { return values[name] }, cognitoTestOrigin)
	if err != nil || !configured {
		t.Fatalf("valid settings rejected: %v", err)
	}
	if config.callbackURL != "http://localhost:5173/auth/cognito/callback" || config.logoutReturn != "http://localhost:5173/" {
		t.Fatalf("callback %q, sign-out return %q", config.callbackURL, config.logoutReturn)
	}
	values[publicOriginEnv] = "http://kafka3o.example"
	if _, _, err := loadCognitoConfig(func(name string) string { return values[name] }, cognitoTestOrigin); !errors.Is(err, errInvalidCognitoConfig) {
		t.Fatalf("plain HTTP public origin accepted: %v", err)
	}
}

// The services, not only the settings, must accept the loopback HTTP public origin used on EKS-D.
func TestCognitoServicesBuildWithALoopbackHTTPPublicOrigin(t *testing.T) {
	f := newCognitoDiscoveryFixture(t)
	values := f.provider.environment()
	values[publicOriginEnv] = "http://localhost:5173"
	config, _, err := loadCognitoConfig(func(name string) string { return values[name] }, cognitoTestOrigin)
	if err != nil {
		t.Fatal(err)
	}
	services, err := newCognitoServices(context.Background(), f.db, config, rand.Reader, time.Now)
	if err != nil {
		t.Fatalf("Cognito services rejected the public origin: %v", err)
	}
	if !strings.Contains(services.LogoutURL, "logout_uri=http%3A%2F%2Flocalhost%3A5173%2F") {
		t.Fatalf("sign-out does not return to the public origin: %s", services.LogoutURL)
	}
}
