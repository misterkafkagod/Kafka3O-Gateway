package main

import (
	"fmt"
	"net"
	"net/url"
	"strings"
)

const publicOriginEnv = "KAFKA3O_CONSOLE_PUBLIC_ORIGIN"

// cognitoReturnOrigin is the browser-facing origin Cognito returns to, for deployments where the browser
// reaches the Console through a front on another origin. It defaults to the Console's own origin. HTTP is
// accepted only for a loopback host, which browsers treat as a secure context and Cognito allows as a callback.
func cognitoReturnOrigin(getenv func(string) string, origin string) (string, error) {
	value := getenv(publicOriginEnv)
	if value == "" {
		return origin, nil
	}
	invalid := fmt.Errorf("%w: %s must be an HTTPS origin, or HTTP on localhost or a loopback address, without a path",
		errInvalidCognitoConfig, publicOriginEnv)
	if strings.TrimSpace(value) != value || len(value) > 2048 {
		return "", invalid
	}
	parsed, err := url.Parse(value)
	if err != nil || parsed.Host == "" || parsed.Hostname() == "" || parsed.User != nil || parsed.Opaque != "" ||
		parsed.Path != "" || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || parsed.RawFragment != "" {
		return "", invalid
	}
	switch parsed.Scheme {
	case "https":
	case "http":
		host := parsed.Hostname()
		if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return "", invalid
		}
	default:
		return "", invalid
	}
	return parsed.Scheme + "://" + parsed.Host, nil
}
