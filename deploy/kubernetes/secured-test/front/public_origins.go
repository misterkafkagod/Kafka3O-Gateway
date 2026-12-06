package main

import (
	"fmt"
	"net/url"
	"strings"
)

// frontOrigins maps each Host header the front accepts to the one browser Origin allowed with it. The forwarded
// loopback origin is always present; value adds comma-separated HTTPS origins (no path, no default port) for a
// reverse proxy that serves the UI on a real host name and keeps the Host header.
func frontOrigins(value string) (map[string]string, error) {
	origins := map[string]string{browserHost: browserOrigin}
	for _, item := range strings.Split(value, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		parsed, err := url.Parse(item)
		if err != nil || parsed.Scheme != "https" || parsed.Hostname() == "" || parsed.User != nil || parsed.Opaque != "" ||
			parsed.Path != "" || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" ||
			parsed.Port() == "443" || strings.ToLower(parsed.Host) != parsed.Host {
			return nil, fmt.Errorf("public origin %q must be a lowercase https://host[:port] with no path and no :443", item)
		}
		origins[parsed.Host] = "https://" + parsed.Host
	}
	return origins, nil
}
