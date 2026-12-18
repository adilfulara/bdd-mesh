package mesh

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func TestCallTimeout(t *testing.T) {
	curl, echo := requestWorkloads()
	base := From(curl).GET(echo, "/get").Expect(200)
	if got := base.MaxTime(); got != DefaultCallTimeout {
		t.Errorf("default = %s, want %s", got, DefaultCallTimeout)
	}
	if got := base.Timeout(0).MaxTime(); got != DefaultCallTimeout {
		t.Errorf("zero = %s, want the default %s", got, DefaultCallTimeout)
	}
	if base.Timeout(time.Second).MaxTime() != time.Second || base.MaxTime() != DefaultCallTimeout {
		t.Error("Timeout must return a copy and set the value")
	}
}

func TestCallTimeoutInCurlArgs(t *testing.T) {
	curl, echo := requestWorkloads()
	base := From(curl).GET(echo, "/get").Expect(200)
	for _, tc := range []struct {
		req  Request
		want string
	}{
		{base, "5"},
		{base.Timeout(10 * time.Second), "10"},
		{base.Timeout(1500 * time.Millisecond), "1.5"},
	} {
		cmd := tc.req.curlCommand("ns", echo)
		i := slices.Index(cmd, "--max-time")
		if i < 0 || cmd[i+1] != tc.want {
			t.Errorf("--max-time = %q, want %q", cmd, tc.want)
		}
	}
}

func TestCallTimeoutValidate(t *testing.T) {
	curl, echo := requestWorkloads()
	err := From(curl).GET(echo, "/get").Expect(200).Timeout(-time.Second).Validate()
	if err == nil || !strings.Contains(err.Error(), "must not be negative") {
		t.Errorf("Validate = %v, want a negative timeout error", err)
	}
	// Below 1ms curl may read the limit as none, so Validate rejects it.
	err = From(curl).GET(echo, "/get").Expect(200).Timeout(500 * time.Microsecond).Validate()
	if err == nil || !strings.Contains(err.Error(), "at least 1ms") {
		t.Errorf("Validate = %v, want a too-small timeout error", err)
	}
	if err := From(curl).GET(echo, "/get").Expect(200).Timeout(time.Millisecond).Validate(); err != nil {
		t.Errorf("Validate rejected 1ms: %v", err)
	}
	name := From(curl).GET(echo, "/get").Expect(200).Timeout(time.Second).Name()
	if name != "check curl -> echo GET /get wants 200" {
		t.Errorf("Name = %q, Timeout must not change it", name)
	}
}

func TestWorkloadReadyWithin(t *testing.T) {
	w := EchoServer("echo").In("ns-server")
	if got := w.ReadyTimeout(); got != DefaultReadyWithin {
		t.Errorf("default = %s, want %s", got, DefaultReadyWithin)
	}
	if got := w.ReadyWithin(0).ReadyTimeout(); got != DefaultReadyWithin {
		t.Errorf("zero = %s, want the default %s", got, DefaultReadyWithin)
	}
	if w.ReadyWithin(7*time.Second).ReadyTimeout() != 7*time.Second ||
		w.ReadyTimeout() != DefaultReadyWithin {
		t.Error("ReadyWithin must return a copy and set the value")
	}
	if err := w.ReadyWithin(-time.Second).Validate(); err == nil ||
		!strings.Contains(err.Error(), "must not be negative") {
		t.Errorf("Validate = %v, want a negative timeout error", err)
	}
	// The copy must not share the labels map with the original.
	w.ReadyWithin(time.Second).labels["x"] = "y"
	if _, shared := w.labels["x"]; shared {
		t.Error("ReadyWithin shares the labels map with the original")
	}
	if deployWorkName(w.ReadyWithin(time.Second).Name()) != deployWorkName(w.Name()) {
		t.Error("ReadyWithin must not change the work name")
	}
}
