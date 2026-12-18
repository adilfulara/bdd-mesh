package steps

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"time"

	"sigs.k8s.io/yaml"

	"github.com/adilfulara/bdd-mesh/pkg/mesh"
)

// The defaults of every timeout. bdd.yaml can override each one.
const (
	defaultCheck      = 2 * time.Minute
	defaultCheckEvery = 2 * time.Second
	defaultScenario   = 5 * time.Minute
	defaultCleanup    = 30 * time.Second
)

// Config holds the suite settings that bdd.yaml can override, plus optional runtime flags.
type Config struct {
	Timeouts Timeouts
	Log      LogConfig
	Gateway  mesh.GatewayConfig
	Vars     map[string]string // environment values for cells, doc strings and jq
	RunID    string            // optional; from BDD_RUN_ID, not bdd.yaml
}

// LogConfig sets how much the suite prints.
type LogConfig struct {
	Level slog.Level // debug, info (the default), warn or error, in any case
}

// Timeouts are the time limits of the suite.
type Timeouts struct {
	Check      time.Duration // how long a response check retries
	CheckEvery time.Duration // pause between check tries
	Call       time.Duration // one curl try
	Ready      time.Duration // wait for the pods of a workload to be Ready
	Scenario   time.Duration // limit for one scenario
	Cleanup    time.Duration // limit for each cleanup
}

// DefaultConfig returns the settings that apply when bdd.yaml sets nothing.
func DefaultConfig() Config {
	return Config{
		Timeouts: Timeouts{
			Check:      defaultCheck,
			CheckEvery: defaultCheckEvery,
			Call:       mesh.DefaultCallTimeout,
			Ready:      mesh.DefaultReadyWithin,
			Scenario:   defaultScenario,
			Cleanup:    defaultCleanup,
		},
		Log: LogConfig{Level: slog.LevelInfo},
		Gateway: mesh.GatewayConfig{
			Service: mesh.DefaultGatewayService,
			Port:    mesh.DefaultGatewayPort,
		},
	}
}

// withDefaults fills each field that is zero or less from the defaults, so a Config built by
// hand cannot remove a limit or break the retry loop.
func (t Timeouts) withDefaults() Timeouts {
	d := DefaultConfig().Timeouts
	fill := func(v *time.Duration, def time.Duration) {
		if *v <= 0 {
			*v = def
		}
	}
	fill(&t.Check, d.Check)
	fill(&t.CheckEvery, d.CheckEvery)
	fill(&t.Call, d.Call)
	fill(&t.Ready, d.Ready)
	fill(&t.Scenario, d.Scenario)
	fill(&t.Cleanup, d.Cleanup)
	return t
}

// rawValue is a duration as written in the file. It records that the key is there, even
// when it has no value, so a key with no value is an error and not a silent default.
type rawValue struct {
	set  bool
	json []byte // the value as JSON, "null" when the key has no value
}

func (r *rawValue) UnmarshalJSON(b []byte) error {
	r.set, r.json = true, append([]byte(nil), b...)
	return nil
}

// text returns the value as a string, or "" when the key has no value. A value that is not
// text is an error that says what the key wants.
func (r rawValue) text(want string) (string, error) {
	var s *string
	if err := json.Unmarshal(r.json, &s); err != nil {
		return "", errors.New(want)
	}
	if s == nil {
		return "", nil
	}
	return *s, nil
}

// port parses the value as a TCP port number (1-65535).
func (r rawValue) port() (int32, error) {
	if string(r.json) == "null" {
		return 0, errors.New("needs a port number, for example 80")
	}
	var n int
	if err := json.Unmarshal(r.json, &n); err != nil {
		return 0, errors.New("want a port number, for example 80")
	}
	if n < 1 || n > 65535 {
		return 0, fmt.Errorf("%d must be between 1 and 65535", n)
	}
	return int32(n), nil
}

// configFile is the shape of bdd.yaml. Durations stay strings until they are parsed, so an
// error can name the key.
type configFile struct {
	Timeouts struct {
		Check      rawValue `json:"check"`
		CheckEvery rawValue `json:"checkEvery"`
		Call       rawValue `json:"call"`
		Ready      rawValue `json:"ready"`
		Scenario   rawValue `json:"scenario"`
		Cleanup    rawValue `json:"cleanup"`
	} `json:"timeouts"`
	Log struct {
		Level rawValue `json:"level"`
	} `json:"log"`
	Gateway struct {
		Address rawValue `json:"address"`
		Service rawValue `json:"service"`
		Port    rawValue `json:"port"`
	} `json:"gateway"`
	Vars map[string]rawValue `json:"vars"`
}

// LoadConfig reads bdd.yaml. A missing key keeps its default. An unknown key, a bad duration
// or a value of zero or less is an error that names the file and the key.
func LoadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config: %w", err)
	}
	var f configFile
	if err := yaml.UnmarshalStrict(data, &f); err != nil {
		return Config{}, fmt.Errorf("config %s: %w", path, err)
	}
	cfg := DefaultConfig()
	t, raw := &cfg.Timeouts, f.Timeouts
	var errs []error
	for _, k := range []struct {
		key string
		raw rawValue
		dst *time.Duration
	}{
		{"check", raw.Check, &t.Check},
		{"checkEvery", raw.CheckEvery, &t.CheckEvery},
		{"call", raw.Call, &t.Call},
		{"ready", raw.Ready, &t.Ready},
		{"scenario", raw.Scenario, &t.Scenario},
		{"cleanup", raw.Cleanup, &t.Cleanup},
	} {
		if !k.raw.set {
			continue
		}
		var d time.Duration
		text, err := k.raw.text("want a duration as text, for example 30s")
		if err == nil && text == "" {
			err = errors.New("needs a value, for example 30s")
		}
		if err == nil {
			d, err = time.ParseDuration(text)
		}
		if err == nil && d <= 0 {
			err = fmt.Errorf("%s must be more than zero", text)
		}
		if err == nil && k.dst == &t.Call && d < time.Millisecond {
			// curl may read a smaller --max-time as no limit.
			err = fmt.Errorf("%s must be at least 1ms", text)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("config %s: timeouts.%s: %w", path, k.key, err))
			continue
		}
		*k.dst = d
	}
	if f.Log.Level.set {
		text, err := f.Log.Level.text("want one of debug, info, warn, error")
		if err == nil && text == "" {
			err = errors.New("needs a value: debug, info, warn or error")
		}
		if err == nil {
			err = cfg.Log.Level.UnmarshalText([]byte(text))
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("config %s: log.level: %w", path, err))
		}
	}
	if f.Gateway.Address.set {
		text, err := f.Gateway.Address.text("want host:port as text, for example 127.0.0.1:8080")
		if err == nil && text == "" {
			err = errors.New("needs a value, for example 127.0.0.1:8080")
		}
		if err == nil {
			err = (mesh.GatewayConfig{Address: text}).Validate()
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("config %s: gateway.address: %w", path, err))
		} else {
			cfg.Gateway.Address = text
		}
	}
	if f.Gateway.Service.set {
		text, err := f.Gateway.Service.text(
			"want <namespace>/<name>, for example istio-ingress/istio-ingress",
		)
		if err == nil && text == "" {
			err = errors.New("needs a value, for example istio-ingress/istio-ingress")
		}
		if err == nil {
			err = (mesh.GatewayConfig{Service: text}).Validate()
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("config %s: gateway.service: %w", path, err))
		} else {
			cfg.Gateway.Service = text
		}
	}
	if f.Gateway.Port.set {
		port, err := f.Gateway.Port.port()
		if err != nil {
			errs = append(errs, fmt.Errorf("config %s: gateway.port: %w", path, err))
		} else {
			cfg.Gateway.Port = port
		}
	}
	errs = append(errs, loadVars(path, f.Vars, &cfg)...)
	if err := errors.Join(errs...); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// loadVars reads the vars map. Each value must be text, so a YAML number or boolean is an error
// that tells the author to quote it.
func loadVars(path string, raw map[string]rawValue, cfg *Config) []error {
	if len(raw) == 0 {
		return nil
	}
	var errs []error
	vars := make(map[string]string, len(raw))
	for _, name := range slices.Sorted(maps.Keys(raw)) {
		if string(raw[name].json) == "null" {
			errs = append(errs, fmt.Errorf(
				`config %s: vars.%s: needs a value; write "" for an empty value`, path, name,
			))
			continue
		}
		text, err := raw[name].text(`want text; quote numbers and booleans, for example "1"`)
		if err != nil {
			errs = append(errs, fmt.Errorf("config %s: vars.%s: %w", path, name, err))
			continue
		}
		vars[name] = text
	}
	if err := mesh.ValidateVars(vars); err != nil {
		errs = append(errs, fmt.Errorf("config %s: vars: %w", path, err))
	}
	cfg.Vars = vars
	return errs
}
