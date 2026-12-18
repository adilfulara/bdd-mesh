package scenario

import (
	"fmt"
	"strings"
	"time"
)

const (
	kindWork    = "work"
	kindCheck   = "check"
	kindCleanup = "cleanup"

	statusRunning = "running"
	statusPassed  = "passed"
	statusFailed  = "failed"
	statusSkipped = "skipped"
	statusStopped = "stopped"
)

// Report is a snapshot of every work item, check, and cleanup in a scenario, in start order.
type Report struct {
	Scenario string // the suffix
	Began    time.Time
	Lines    []Line // work, checks and cleanups, in start order
}

// Line is the state of one work item, check, or cleanup at the time of the snapshot.
type Line struct {
	Kind     string // "work", "check" or "cleanup"
	Name     string
	Status   string // running, passed, failed, skipped, stopped
	Tries    int    // checks only
	Started  time.Time
	Duration time.Duration
	Err      error
	Cause    string // skipped only: the name of the first failed work
}

// String formats the report with one line per item, showing status, start offset, duration,
// and failure or skip cause.
func (r Report) String() string {
	kindWidth, nameWidth, atWidth := 0, 0, 0
	for _, l := range r.Lines {
		kindWidth = max(kindWidth, len(l.Kind))
		nameWidth = max(nameWidth, len(l.Name))
		atWidth = max(atWidth, len(r.at(l)))
	}
	var b strings.Builder
	fmt.Fprintf(&b, "scenario %s", r.Scenario)
	for _, l := range r.Lines {
		fmt.Fprintf(&b, "\n  %s ", statusSymbol(l.Status))
		if kindWidth > 0 {
			fmt.Fprintf(&b, "%-*s  ", kindWidth, l.Kind)
		}
		fmt.Fprintf(&b, "%-*s  ", nameWidth, l.Name)
		if atWidth > 0 {
			fmt.Fprintf(&b, "%-*s  ", atWidth, r.at(l))
		}
		b.WriteString(l.detail())
	}
	return b.String()
}

// at formats when l started as an offset from Began.
func (r Report) at(l Line) string {
	if l.Started.IsZero() || r.Began.IsZero() {
		return ""
	}
	return "+" + formatDuration(l.Started.Sub(r.Began))
}

func (l Line) detail() string {
	switch l.Status {
	case statusPassed, statusRunning:
		return formatWithTries(l.Duration, l.Tries)
	case statusFailed:
		head := formatWithTries(l.Duration, l.Tries)
		if msg := oneLine(l.Err); msg != "" {
			return head + "  " + msg
		}
		return head
	case statusSkipped:
		if l.Cause != "" {
			return fmt.Sprintf("skipped: %q failed", l.Cause)
		}
		return statusSkipped
	case statusStopped:
		return formatWithTries(l.Duration, l.Tries) + "  " + statusStopped
	default:
		return l.Status
	}
}

func statusSymbol(status string) string {
	switch status {
	case statusPassed:
		return "✓"
	case statusFailed:
		return "✗"
	case statusSkipped:
		return "⊘"
	case statusRunning:
		return "▶"
	case statusStopped:
		return "–"
	default:
		return "·"
	}
}

// formatDuration shows times under one second in milliseconds (42ms) and longer times in
// tenths of a second (1.3s).
func formatDuration(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	if ms := d.Round(time.Millisecond); ms < time.Second {
		return fmt.Sprintf("%dms", ms.Milliseconds())
	}
	return d.Round(100 * time.Millisecond).String()
}

func formatWithTries(d time.Duration, tries int) string {
	s := formatDuration(d)
	switch {
	case tries == 1:
		return s + " (1 try)"
	case tries > 1:
		return fmt.Sprintf("%s (%d tries)", s, tries)
	default:
		return s
	}
}

// oneLine flattens err to one line. It drops each panic stack but keeps every joined error.
func oneLine(err error) string {
	if err == nil {
		return ""
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		var parts []string
		for _, e := range multi.Unwrap() {
			if msg := oneLine(e); msg != "" {
				parts = append(parts, msg)
			}
		}
		return strings.Join(parts, " ")
	}
	msg, _, _ := strings.Cut(err.Error(), "\ngoroutine ")
	return strings.Join(strings.Fields(msg), " ")
}
