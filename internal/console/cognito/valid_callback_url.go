package cognito

import (
	"net"
	"net/url"
)

// validCallbackURL accepts an HTTPS callback, or HTTP only on localhost or a loopback address: Cognito allows
// such callbacks, and browsers treat loopback HTTP as a secure context (for example a port-forwarded console).
func validCallbackURL(value string) bool {
	if validHTTPSURL(value) {
		return true
	}
	parsed, err := url.Parse(value)
	if err != nil || parsed.Scheme != "http" {
		return false
	}
	host := parsed.Hostname()
	if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return false
	}
	https := *parsed
	https.Scheme = "https"
	return validHTTPSURL(https.String())
}
