package main

import "testing"

func TestFrontOriginsKeepsLocalhostAndAcceptsOnlyPlainHTTPSOrigins(t *testing.T) {
	origins, err := frontOrigins("")
	if err != nil || len(origins) != 1 || origins["localhost:5173"] != "http://localhost:5173" {
		t.Fatalf("default origins = %v, %v", origins, err)
	}
	origins, err = frontOrigins("https://a.duckdns.org, https://b.example:8443")
	if err != nil || origins["a.duckdns.org"] != "https://a.duckdns.org" || origins["b.example:8443"] != "https://b.example:8443" ||
		origins["localhost:5173"] != "http://localhost:5173" {
		t.Fatalf("origins = %v, %v", origins, err)
	}
	for _, bad := range []string{
		"http://a.duckdns.org", "https://a.duckdns.org/", "https://a.duckdns.org/ui", "https://a.duckdns.org:443",
		"https://A.duckdns.org", "https://user@a.duckdns.org", "https://a.duckdns.org?x", "https://a.duckdns.org#x",
		"a.duckdns.org", "https://",
	} {
		if _, err := frontOrigins(bad); err == nil {
			t.Fatalf("%q was accepted", bad)
		}
	}
}
