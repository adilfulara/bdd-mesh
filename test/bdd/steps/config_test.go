package steps

import (
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "bdd.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadConfigDefaults(t *testing.T) {
	for name, body := range map[string]string{
		"empty file":      "",
		"comments only":   "# nothing\ntimeouts:\n  # check: 1s\n",
		"timeouts no key": "timeouts: {}\n",
	} {
		t.Run(name, func(t *testing.T) {
			got, err := LoadConfig(writeConfig(t, body))
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, DefaultConfig()) {
				t.Errorf("got %+v, want the defaults", got)
			}
		})
	}
}

func TestLoadConfigPartialOverride(t *testing.T) {
	got, err := LoadConfig(writeConfig(t, "timeouts:\n  check: 10s\n  call: 1500ms\n"))
	if err != nil {
		t.Fatal(err)
	}
	want := DefaultConfig()
	want.Timeouts.Check = 10 * time.Second
	want.Timeouts.Call = 1500 * time.Millisecond
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestLoadConfigLogLevel(t *testing.T) {
	for text, want := range map[string]slog.Level{
		"error": slog.LevelError, "info": slog.LevelInfo, "debug": slog.LevelDebug,
		"warn": slog.LevelWarn, "DEBUG": slog.LevelDebug,
	} {
		got, err := LoadConfig(writeConfig(t, "log:\n  level: "+text+"\n"))
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		if got.Log.Level != want {
			t.Errorf("%s: level = %v, want %v", text, got.Log.Level, want)
		}
	}
	if DefaultConfig().Log.Level != slog.LevelInfo {
		t.Errorf("default level = %v, want info", DefaultConfig().Log.Level)
	}
}

func TestLoadConfigNonTextValueNamesWhatTheKeyWants(t *testing.T) {
	for body, want := range map[string]string{
		"timeouts:\n  check: [1]\n": "want a duration as text, for example 30s",
		"log:\n  level: [1]\n":      "want one of debug, info, warn, error",
	} {
		_, err := LoadConfig(writeConfig(t, body))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: error %v, want it to contain %q", body, err, want)
		}
	}
}

func TestLoadConfigErrors(t *testing.T) {
	cases := map[string]struct{ body, want string }{
		"unknown key":         {"timeouts:\n  chek: 10s\n", "chek"},
		"unknown section":     {"timeout:\n  check: 10s\n", "timeout"},
		"bad duration":        {"timeouts:\n  ready: soon\n", "timeouts.ready"},
		"zero":                {"timeouts:\n  scenario: 0s\n", "timeouts.scenario"},
		"negative":            {"timeouts:\n  cleanup: -5s\n", "timeouts.cleanup"},
		"not a string":        {"timeouts:\n  check: [1]\n", "timeouts.check"},
		"no value":            {"timeouts:\n  check:\n", "timeouts.check"},
		"no value last":       {"timeouts:\n  checkEvery:\n  call: 5s\n", "timeouts.checkEvery"},
		"empty text":          {"timeouts:\n  ready: \"\"\n", "timeouts.ready"},
		"bad level":           {"log:\n  level: loud\n", "log.level"},
		"level no value":      {"log:\n  level:\n", "log.level"},
		"level not text":      {"log:\n  level: [1]\n", "log.level"},
		"unknown log key":     {"log:\n  lvl: info\n", "lvl"},
		"gateway bad address": {"gateway:\n  address: http://127.0.0.1:80\n", "gateway.address"},
		"gateway no port":     {"gateway:\n  address: 127.0.0.1\n", "gateway.address"},
		"gateway empty addr":  {"gateway:\n  address: \"\"\n", "gateway.address"},
		"gateway bad service": {"gateway:\n  service: istio-ingress\n", "gateway.service"},
		"gateway port zero":   {"gateway:\n  port: 0\n", "gateway.port"},
		"gateway port high":   {"gateway:\n  port: 70000\n", "gateway.port"},
		"gateway port string": {"gateway:\n  port: \"80\"\n", "gateway.port"},
		"gateway port null":   {"gateway:\n  port:\n", "gateway.port"},
		"unknown gateway key": {"gateway:\n  host: x\n", "host"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			path := writeConfig(t, tc.body)
			_, err := LoadConfig(path)
			if err == nil {
				t.Fatal("want an error")
			}
			if !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), path) {
				t.Errorf("error %q should name the file %q and %q", err, path, tc.want)
			}
		})
	}
}

func TestLoadConfigCallBelowOneMillisecond(t *testing.T) {
	path := writeConfig(t, "timeouts:\n  call: 500us\n")
	if _, err := LoadConfig(path); err == nil || !strings.Contains(err.Error(), "timeouts.call") {
		t.Errorf("got %v, want an error for timeouts.call", err)
	}
	got, err := LoadConfig(writeConfig(t, "timeouts:\n  call: 1ms\n"))
	if err != nil || got.Timeouts.Call != time.Millisecond {
		t.Errorf("got %+v, %v, want 1ms accepted", got, err)
	}
}

func TestTimeoutsWithDefaults(t *testing.T) {
	if got := (Timeouts{}).withDefaults(); got != DefaultConfig().Timeouts {
		t.Errorf("zero value: got %+v, want the defaults", got)
	}
	set := Timeouts{
		Check: time.Second, CheckEvery: 2 * time.Second, Call: 3 * time.Second,
		Ready: 4 * time.Second, Scenario: 5 * time.Second, Cleanup: 6 * time.Second,
	}
	if got := set.withDefaults(); got != set {
		t.Errorf("set values changed: got %+v, want %+v", got, set)
	}
	negative := Timeouts{Check: -time.Second, Cleanup: -1}
	if got := negative.withDefaults(); got != DefaultConfig().Timeouts {
		t.Errorf("negative values: got %+v, want the defaults", got)
	}
	part := Timeouts{Check: time.Second}.withDefaults()
	want := DefaultConfig().Timeouts
	want.Check = time.Second
	if part != want {
		t.Errorf("partial: got %+v, want %+v", part, want)
	}
}

func TestLoadConfigMissingFile(t *testing.T) {
	_, err := LoadConfig(filepath.Join(t.TempDir(), "nope.yaml"))
	if err == nil || !strings.Contains(err.Error(), "nope.yaml") {
		t.Errorf("got %v, want an error that names the file", err)
	}
	// The suite tells a missing default file from other errors with errors.Is.
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("got %v, want it to wrap fs.ErrNotExist", err)
	}
}

func TestLoadConfigGatewayOverrides(t *testing.T) {
	body := "gateway:\n  address: 127.0.0.1:8080\n  service: gw-ns/gw-svc\n  port: 8080\n"
	got, err := LoadConfig(writeConfig(t, body))
	if err != nil {
		t.Fatal(err)
	}
	want := mesh.GatewayConfig{
		Address: "127.0.0.1:8080",
		Service: "gw-ns/gw-svc",
		Port:    8080,
	}
	if got.Gateway != want {
		t.Errorf("Gateway = %+v, want %+v", got.Gateway, want)
	}
}

func TestLoadConfigVars(t *testing.T) {
	got, err := LoadConfig(writeConfig(t, "vars:\n  stable_rev: stable\n  rev_num: \"1\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"stable_rev": "stable", "rev_num": "1"}
	if !reflect.DeepEqual(got.Vars, want) {
		t.Errorf("vars = %v, want %v", got.Vars, want)
	}

	_, err = LoadConfig(writeConfig(t, "vars:\n  rev_num: 1\n  suffix: x\n  empty:\n"))
	for _, want := range []string{
		"vars.rev_num: want text; quote numbers",
		`"suffix" is reserved`,
		"vars.empty: needs a value",
	} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("err = %v, want %q", err, want)
		}
	}
}
