// Package retry polls an operation until it passes, with a pause between tries.
package retry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

// Config sets the pause between tries and how long to keep trying.
type Config struct {
	Every, Within time.Duration

	// Logger gets one DEBUG line per try. A nil Logger logs nothing.
	Logger *slog.Logger
}

// StopError wraps an error that must not be retried.
type StopError struct{ Err error }

func (e StopError) Error() string { return e.Err.Error() }
func (e StopError) Unwrap() error { return e.Err }

// Poll calls try until it passes. ctx carries the poll deadline and parent is the outer
// context, so a canceled caller stays separate from a poll timeout. Poll returns the number
// of tries started, whether it stopped because parent ended, and the final error.
func Poll(parent, ctx context.Context, cfg Config, try func(n int) error) (int, bool, error) {
	var h history
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	var pause *time.Timer
	defer func() {
		if pause != nil {
			pause.Stop()
		}
	}()
	tries := 0
	for {
		if ctx.Err() != nil {
			stopped, err := giveUp(parent, cfg, tries, nil, h)
			return tries, stopped, err
		}
		tries++
		err := try(tries)
		logTry(ctx, log, tries, err)
		var stop StopError
		switch {
		case err == nil:
			return tries, false, nil
		case errors.As(err, &stop):
			if top, ok := err.(StopError); ok {
				return tries, false, top.Err
			}
			return tries, false, err
		case ctx.Err() != nil && isContextErr(err):
			stopped, giveErr := giveUp(parent, cfg, tries, err, h)
			return tries, stopped, giveErr
		default:
			h.add(err)
		}
		if ctx.Err() != nil {
			stopped, giveErr := giveUp(parent, cfg, tries, nil, h)
			return tries, stopped, giveErr
		}
		if pause == nil {
			pause = time.NewTimer(cfg.Every)
		} else {
			pause.Reset(cfg.Every)
		}
		select {
		case <-ctx.Done():
			stopped, giveErr := giveUp(parent, cfg, tries, nil, h)
			return tries, stopped, giveErr
		case <-pause.C:
		}
	}
}

// logTry logs the result of try number n.
func logTry(ctx context.Context, log *slog.Logger, n int, err error) {
	if err == nil {
		log.DebugContext(ctx, "poll try", "try", n, "status", "passed")
		return
	}
	log.DebugContext(ctx, "poll try", "try", n, "status", "failed", "err", err)
}

// giveUp builds the error for a poll that ended early. A parent that ended wins,
// so the caller sees cancellation instead of a poll timeout.
func giveUp(
	parent context.Context,
	cfg Config,
	tries int,
	cutErr error,
	h history,
) (stopped bool, err error) {
	last := h.last()
	if pErr := context.Cause(parent); pErr != nil {
		return true, errors.Join(pErr, last)
	}
	count := formatTries(tries, cutErr != nil)
	if last == nil {
		if cutErr != nil {
			return false, fmt.Errorf("gave up after %s%s: %w", cfg.Within, count, cutErr)
		}
		return false, fmt.Errorf(
			"gave up after %s%s: %w",
			cfg.Within,
			count,
			context.DeadlineExceeded,
		)
	}
	return false, fmt.Errorf("gave up after %s%s: %s%w", cfg.Within, count, h.earlier(), last)
}

func formatTries(tries int, cutShort bool) string {
	if tries == 0 {
		return ""
	}
	var base string
	if tries == 1 {
		base = ", 1 try"
	} else {
		base = fmt.Sprintf(", %d tries", tries)
	}
	if cutShort {
		return base + " (the last one was cut short)"
	}
	return base
}

func isContextErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// shownRuns is how many runs of errors the give-up error lists before the last run.
const shownRuns = 2

// history records tries that gave a result. A try cut short by the poll deadline is counted
// in the total try count, not in the error runs, so the last real error stays visible.
type history struct {
	runs []run
}

type run struct {
	err   error // the latest error of the run
	count int
}

func (h *history) add(err error) {
	if n := len(h.runs); n > 0 && h.runs[n-1].err.Error() == err.Error() {
		h.runs[n-1].err = err
		h.runs[n-1].count++
		return
	}
	h.runs = append(h.runs, run{err: err, count: 1})
}

// last is the latest recorded error, or nil.
func (h history) last() error {
	if len(h.runs) == 0 {
		return nil
	}
	return h.runs[len(h.runs)-1].err
}

// earlier lists the runs before the last one, and gives the size of the last run. It is
// empty when every error had the same text.
func (h history) earlier() string {
	if len(h.runs) < 2 {
		return ""
	}
	var b strings.Builder
	prev := h.runs[:len(h.runs)-1]
	if hidden := len(prev) - shownRuns; hidden > 0 {
		n := 0
		for _, r := range prev[:hidden] {
			n += r.count
		}
		if n == 1 {
			b.WriteString("1 earlier try not shown, then ")
		} else {
			fmt.Fprintf(&b, "%d earlier tries not shown, then ", n)
		}
		prev = prev[hidden:]
	}
	for _, r := range prev {
		fmt.Fprintf(&b, "%dx %v, then ", r.count, r.err)
	}
	fmt.Fprintf(&b, "%dx ", h.runs[len(h.runs)-1].count)
	return b.String()
}
