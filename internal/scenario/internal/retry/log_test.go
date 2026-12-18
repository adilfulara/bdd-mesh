package retry

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func pollLog(t *testing.T, level slog.Level) string {
	t.Helper()
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: level}))
	cfg := Config{Every: time.Millisecond, Within: time.Second, Logger: log}
	_, _, err := Poll(t.Context(), t.Context(), cfg, func(n int) error {
		if n == 1 {
			return errors.New("got 403")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

func TestPollLogsEachTryAtDebug(t *testing.T) {
	got := pollLog(t, slog.LevelDebug)
	for _, want := range []string{
		"level=DEBUG", `msg="poll try"`, "try=1", "status=failed", `err="got 403"`,
		"try=2", "status=passed",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("log %q misses %q", got, want)
		}
	}
}

func TestPollTriesAreHiddenAtInfo(t *testing.T) {
	if got := pollLog(t, slog.LevelInfo); got != "" {
		t.Errorf("log = %q, want nothing at INFO", got)
	}
}
