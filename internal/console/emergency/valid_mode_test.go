package emergency

import (
	"strings"
	"testing"
	"time"
)

func TestValidMode(t *testing.T) {
	start := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	valid := Mode{ID: "m", SessionID: "s", ClusterID: "kafka-b", Reason: "Broker disk full", Method: MethodPassword,
		StartedAt: start, ExpiresAt: start.Add(Lifetime)}
	if !ValidMode(valid) {
		t.Fatal("a complete 30-minute mode must be valid")
	}
	for name, change := range map[string]func(*Mode){
		"no id":         func(m *Mode) { m.ID = "" },
		"no session":    func(m *Mode) { m.SessionID = "" },
		"no cluster":    func(m *Mode) { m.ClusterID = "" },
		"blank reason":  func(m *Mode) { m.Reason = "" },
		"padded reason": func(m *Mode) { m.Reason = " Broker disk full" },
		"control":       func(m *Mode) { m.Reason = "Broker\ndisk" },
		"long reason":   func(m *Mode) { m.Reason = strings.Repeat("a", 513) },
		"method":        func(m *Mode) { m.Method = "sms" },
		"longer":        func(m *Mode) { m.ExpiresAt = start.Add(Lifetime + time.Nanosecond) },
		"shorter":       func(m *Mode) { m.ExpiresAt = start.Add(Lifetime - time.Second) },
		"no start":      func(m *Mode) { m.StartedAt = time.Time{} },
	} {
		mode := valid
		change(&mode)
		if ValidMode(mode) {
			t.Errorf("%s: must be invalid", name)
		}
	}
	if !ValidReason(strings.Repeat("é", 256)) {
		t.Error("512 bytes of UTF-8 must be a valid reason")
	}
}
