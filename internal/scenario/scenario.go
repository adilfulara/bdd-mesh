// Package scenario runs a scenario's background work, checks, cleanups, and reports. It knows nothing about the
// system under test and imports only the standard library and its own internal packages.
package scenario

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	suffixBytes           = 4
	defaultStopGrace      = 30 * time.Second
	defaultCleanupTimeout = 30 * time.Second
)

// Options configures a Scenario created by NewScenario.
type Options struct {
	Timeout        time.Duration // the whole scenario; 0 means no limit
	StopGrace      time.Duration // how long Teardown waits for work to stop; default 30s
	CleanupTimeout time.Duration // the limit for each cleanup; default 30s
	Logger         *slog.Logger  // nil logs nothing
}

// Scenario holds the generic state of one scenario: its suffix, logger, context, started work,
// checks, and cleanups. A domain package embeds it and stores domain state alongside it.
type Scenario struct {
	suffix         string
	logger         *slog.Logger // never nil; safe for concurrent use
	ctx            context.Context
	cancel         context.CancelFunc
	began          time.Time
	stopGrace      time.Duration
	cleanupTimeout time.Duration

	teardownOnce sync.Once

	mu          sync.Mutex // guards the fields below; never held while work or cleanup runs
	works       map[string]*work
	workList    []*work
	lines       []*lineRecord
	cleanups    []cleanupEntry
	waiting     map[*work]map[*work]int
	ending      bool // Teardown or StopAndKeep has started: refuse new work
	deferClosed bool // cleanups have started (or were kept): Cleanup registration is closed
	kept        bool // StopAndKeep ran: a late Cleanup logs without running
}

type cleanupEntry struct {
	name string
	fn   func(ctx context.Context) error
}

type lineRecord struct {
	kind     string
	name     string
	status   string
	tries    int
	started  time.Time
	duration time.Duration
	err      error
	cause    string
}

// NewScenario creates a scenario whose work stops when parent ends, when Timeout passes, or
// when Teardown runs. A nil parent uses context.Background. A nil Logger logs nothing.
func NewScenario(parent context.Context, opts Options) *Scenario {
	if parent == nil {
		parent = context.Background()
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	stopGrace := opts.StopGrace
	if stopGrace <= 0 {
		stopGrace = defaultStopGrace
	}
	cleanupTimeout := opts.CleanupTimeout
	if cleanupTimeout <= 0 {
		cleanupTimeout = defaultCleanupTimeout
	}
	var ctx context.Context
	var cancel context.CancelFunc
	if opts.Timeout > 0 {
		ctx, cancel = context.WithTimeout(parent, opts.Timeout)
	} else {
		ctx, cancel = context.WithCancel(parent)
	}
	suffix := newSuffix()
	return &Scenario{
		suffix:         suffix,
		logger:         logger.With("scenario", suffix),
		ctx:            ctx,
		cancel:         cancel,
		began:          time.Now(),
		stopGrace:      stopGrace,
		cleanupTimeout: cleanupTimeout,
		works:          map[string]*work{},
		waiting:        map[*work]map[*work]int{},
	}
}

// newSuffix returns 8 hex characters that keep parallel scenarios apart.
func newSuffix() string {
	b := make([]byte, suffixBytes)
	_, _ = rand.Read(b) // never fails since Go 1.24
	return hex.EncodeToString(b)
}

// Suffix returns the unique 8-character hex suffix of the scenario.
func (s *Scenario) Suffix() string { return s.suffix }

// Logger returns the scenario's logger. Every line carries scenario=<suffix>.
func (s *Scenario) Logger() *slog.Logger { return s.logger }

// Go starts named work that produces no value. It returns at once.
func (s *Scenario) Go(name string, fn func(ctx context.Context) error) error {
	var wrapped func(ctx context.Context) (struct{}, error)
	if fn != nil {
		wrapped = func(ctx context.Context) (struct{}, error) { return struct{}{}, fn(ctx) }
	}
	_, err := Go(s, name, wrapped) // Go checks s, name and fn, in that order
	return err
}

// Wait blocks until every registered work item is final, including work started while Wait
// runs. It returns each first failure once, joined. Calling Wait from inside work fails at once.
func (s *Scenario) Wait(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if caller, ok := ctx.Value(workKey{}).(*work); ok && caller != nil && caller.scenario == s {
		return fmt.Errorf(
			"work %q cannot wait for all work: it would wait on itself",
			caller.name,
		)
	}
	for i := 0; ; i++ {
		s.mu.Lock()
		if i >= len(s.workList) {
			err := s.firstFailuresLocked()
			s.mu.Unlock()
			return err
		}
		w := s.workList[i]
		s.mu.Unlock()

		select {
		case <-w.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Eventually polls fn until it returns nil, Within ends, ctx or the scenario context ends, or
// fn returns StopPolling(err). try counts from 1. The check is marked stopped when ctx or
// the scenario context ends.
func (s *Scenario) Eventually(
	ctx context.Context,
	name string,
	fn func(ctx context.Context, try int) error,
	opts ...PollOption,
) error {
	if name == "" {
		return errors.New("scenario: check needs a name")
	}
	if fn == nil {
		return fmt.Errorf("scenario: check %q has no function", name)
	}
	cfg, err := buildPollConfig(name, opts)
	if err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}

	started := time.Now()
	s.mu.Lock()
	line := s.addLineLocked(kindCheck, name, started)
	s.mu.Unlock()

	tries, stopped, err := runPoll(ctx, s.ctx, name, cfg, fn)
	took := time.Since(started)

	status := statusPassed
	var lineErr error
	switch {
	case err == nil:
		status = statusPassed
	case stopped:
		status = statusStopped
	default:
		status = statusFailed
		lineErr = err
	}

	s.mu.Lock()
	line.status = status
	line.tries = tries
	line.duration = took
	line.err = lineErr
	s.mu.Unlock()

	rounded := took.Round(time.Millisecond)
	switch status {
	case statusPassed:
		s.logger.InfoContext(ctx, "check passed", "task", name, "tries", tries, "took", rounded)
	case statusStopped:
		s.logger.DebugContext(ctx, "check stopped", "task", name, "tries", tries, "took", rounded)
	default:
		s.logger.ErrorContext(ctx, "check failed",
			"task", name, "tries", tries, "took", rounded, "err", err)
	}
	return err
}

// Cleanup registers a cleanup to run during Teardown, newest first. Every registration runs.
// A Cleanup called after Teardown starts cleanups runs at once in the caller and logs an ERROR.
// After StopAndKeep, a late Cleanup logs an ERROR with kept=true and does not run its cleanup.
func (s *Scenario) Cleanup(name string, fn func(ctx context.Context) error) {
	if fn == nil {
		return
	}
	s.mu.Lock()
	if !s.deferClosed {
		s.cleanups = append(s.cleanups, cleanupEntry{name: name, fn: fn})
		s.mu.Unlock()
		return
	}
	kept := s.kept
	s.mu.Unlock()
	if kept {
		s.logger.Error("late cleanup", "name", name, "kept", true)
		return
	}
	s.runLateCleanup(name, fn)
}

// Teardown stops the scenario once: it refuses new work, cancels running work, waits up to
// StopGrace, closes cleanup registration, and runs every cleanup newest first. It shares a sync.Once guard
// with StopAndKeep: whichever runs first wins, and a call while the other runs waits for it
// to finish and returns nil. Pass a context that is not done: the cleanups run with it.
func (s *Scenario) Teardown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var err error
	s.teardownOnce.Do(func() {
		err = s.teardown(ctx)
	})
	return err
}

// StopAndKeep stops the scenario without running registered cleanups. It shares a sync.Once
// guard with Teardown: whichever runs first wins, and a call while the other runs waits for
// it to finish and returns nil. It refuses new work, cancels running work, waits up to
// StopGrace, closes cleanup registration, and returns the names of the registered cleanups, newest first.
// Pass a context that is not done: the stop wait runs with it.
func (s *Scenario) StopAndKeep(ctx context.Context) []string {
	if ctx == nil {
		ctx = context.Background()
	}
	var kept []string
	s.teardownOnce.Do(func() {
		kept = s.stopAndKeep(ctx)
	})
	return kept
}

// Report returns a snapshot of every work item, check, and cleanup, in start order.
func (s *Scenario) Report() Report {
	s.mu.Lock()
	defer s.mu.Unlock()
	lines := make([]Line, 0, len(s.lines))
	for _, rec := range s.lines {
		d := rec.duration
		if rec.status == statusRunning {
			d = time.Since(rec.started)
		}
		lines = append(lines, Line{
			Kind:     rec.kind,
			Name:     rec.name,
			Status:   rec.status,
			Tries:    rec.tries,
			Started:  rec.started,
			Duration: d,
			Err:      rec.err,
			Cause:    rec.cause,
		})
	}
	return Report{Scenario: s.suffix, Began: s.began, Lines: lines}
}

func (s *Scenario) teardown(ctx context.Context) error {
	s.mu.Lock()
	s.ending = true
	works := slices.Clone(s.workList)
	s.mu.Unlock()

	s.cancel()

	stopErr := s.waitForStop(ctx, works)

	s.mu.Lock()
	s.deferClosed = true
	cleanups := slices.Clone(s.cleanups)
	s.mu.Unlock()

	cleanErr := s.runCleanups(ctx, cleanups)
	return errors.Join(stopErr, cleanErr)
}

func (s *Scenario) stopAndKeep(ctx context.Context) []string {
	s.mu.Lock()
	s.ending = true
	works := slices.Clone(s.workList)
	s.mu.Unlock()

	s.cancel()

	_ = s.waitForStop(ctx, works)

	s.mu.Lock()
	s.deferClosed = true
	s.kept = true
	cleanups := slices.Clone(s.cleanups)
	s.mu.Unlock()

	kept := make([]string, 0, len(cleanups))
	for _, c := range slices.Backward(cleanups) {
		kept = append(kept, c.name)
	}
	return kept
}

// waitForStop waits for every work item to exit without spawning a helper goroutine.
func (s *Scenario) waitForStop(ctx context.Context, works []*work) error {
	stopCtx, stopCancel := context.WithTimeout(ctx, s.stopGrace)
	defer stopCancel()

	timedOut := false
	for _, w := range works {
		if timedOut {
			break
		}
		select {
		case <-w.done:
		case <-stopCtx.Done():
			timedOut = true
		}
	}
	if !timedOut {
		return nil
	}
	var stuck []string
	for _, w := range works {
		select {
		case <-w.done:
		default:
			stuck = append(stuck, w.name)
		}
	}
	if len(stuck) == 0 {
		return nil
	}
	err := fmt.Errorf("scenario: work did not stop (%s): %w",
		strings.Join(stuck, ", "), stopCtx.Err())
	s.logger.ErrorContext(ctx, "work did not stop", "err", err)
	return err
}

func (s *Scenario) runCleanups(ctx context.Context, list []cleanupEntry) error {
	var errs []error
	var total time.Duration
	failed := 0
	for _, c := range slices.Backward(list) {
		started := time.Now()
		s.mu.Lock()
		line := s.addLineLocked(kindCleanup, c.name, started)
		s.mu.Unlock()

		cleanCtx, cleanCancel := context.WithTimeout(ctx, s.cleanupTimeout)
		err := invokeCleanup(cleanCtx, c.name, c.fn)
		cleanCancel()

		took := time.Since(started)
		total += took

		status := statusPassed
		if err != nil {
			status = statusFailed
			failed++
			errs = append(errs, fmt.Errorf("%s: %w", c.name, err))
		}
		s.mu.Lock()
		line.status = status
		line.duration = took
		line.err = err
		s.mu.Unlock()

		rounded := took.Round(time.Millisecond)
		if err != nil {
			s.logger.ErrorContext(ctx, "cleanup failed",
				"name", c.name, "took", rounded, "err", err)
		} else {
			s.logger.DebugContext(ctx, "cleanup ran",
				"name", c.name, "status", statusPassed, "took", rounded)
		}
	}
	s.logger.DebugContext(ctx, "cleanup",
		"ran", len(list), "failed", failed, "took", total.Round(time.Millisecond))
	return errors.Join(errs...)
}

func (s *Scenario) runLateCleanup(name string, fn func(ctx context.Context) error) {
	started := time.Now()
	s.mu.Lock()
	line := s.addLineLocked(kindCleanup, name, started)
	s.mu.Unlock()

	cleanCtx, cleanCancel := context.WithTimeout(context.Background(), s.cleanupTimeout)
	err := invokeCleanup(cleanCtx, name, fn)
	cleanCancel()

	took := time.Since(started)
	status := statusPassed
	if err != nil {
		status = statusFailed
	}
	s.mu.Lock()
	line.status = status
	line.duration = took
	line.err = err
	s.mu.Unlock()

	rounded := took.Round(time.Millisecond)
	if err != nil {
		s.logger.ErrorContext(
			context.Background(), "late cleanup",
			"name", name, "took", rounded, "err", err,
		)
	} else {
		s.logger.ErrorContext(
			context.Background(), "late cleanup",
			"name", name, "took", rounded,
		)
	}
}

func (s *Scenario) firstFailuresLocked() error {
	var errs []error
	anyStopped := false
	for _, w := range s.workList {
		switch w.status {
		case statusFailed:
			errs = append(errs, fmt.Errorf("%s: %w", w.name, w.err))
		case statusStopped:
			anyStopped = true
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	if anyStopped {
		return s.ctx.Err()
	}
	return nil
}

func (s *Scenario) addLineLocked(kind, name string, started time.Time) *lineRecord {
	rec := &lineRecord{
		kind:    kind,
		name:    name,
		status:  statusRunning,
		started: started,
	}
	s.lines = append(s.lines, rec)
	return rec
}

// enterWait records that caller is waiting on target and fails at once when that forms a circle.
func (s *Scenario) enterWait(caller, target *work) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if caller == target {
		return fmt.Errorf("%q waits on itself: %s -> %s", caller.name, caller.name, caller.name)
	}
	if path := s.findWaitPathLocked(target, caller); path != nil {
		full := append([]string{caller.name}, path...)
		return fmt.Errorf("%q waits on itself: %s", caller.name, strings.Join(full, " -> "))
	}
	targets := s.waiting[caller]
	if targets == nil {
		targets = map[*work]int{}
		s.waiting[caller] = targets
	}
	targets[target]++
	return nil
}

func (s *Scenario) leaveWait(caller, target *work) {
	s.mu.Lock()
	defer s.mu.Unlock()
	targets := s.waiting[caller]
	if targets == nil {
		return
	}
	if targets[target] <= 1 {
		delete(targets, target)
		if len(targets) == 0 {
			delete(s.waiting, caller)
		}
		return
	}
	targets[target]--
}

func (s *Scenario) findWaitPathLocked(from, goal *work) []string {
	visited := map[*work]bool{from: true}
	var walk func(cur *work) []string
	walk = func(cur *work) []string {
		for next := range s.waiting[cur] {
			if next == goal {
				return []string{cur.name, goal.name}
			}
			if !visited[next] {
				visited[next] = true
				if tail := walk(next); tail != nil {
					return append([]string{cur.name}, tail...)
				}
			}
		}
		return nil
	}
	return walk(from)
}

// invokeCleanup runs one cleanup and turns a panic into an error with its stack.
func invokeCleanup(
	ctx context.Context,
	name string,
	fn func(ctx context.Context) error,
) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("scenario: cleanup %q panicked: %v\n%s", name, r, debug.Stack())
		}
	}()
	return fn(ctx)
}
