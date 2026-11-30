package emergency

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// ValidMode reports whether a mode can be stored: identifiers present, a valid reason, a known method and
// exactly Lifetime between start and expiry.
func ValidMode(mode Mode) bool {
	return mode.ID != "" && len(mode.ID) <= 128 && mode.SessionID != "" && mode.ClusterID != "" && len(mode.ClusterID) <= 128 &&
		ValidReason(mode.Reason) && (mode.Method == MethodPassword || mode.Method == MethodCognito) &&
		!mode.StartedAt.IsZero() && mode.ExpiresAt.Sub(mode.StartedAt) == Lifetime
}

// ValidReason follows the Console's change-reason rules: 1–512 bytes of UTF-8 without surrounding spaces or
// control characters.
func ValidReason(reason string) bool {
	return reason != "" && len(reason) <= 512 && utf8.ValidString(reason) &&
		strings.TrimSpace(reason) == reason && strings.IndexFunc(reason, unicode.IsControl) < 0
}
