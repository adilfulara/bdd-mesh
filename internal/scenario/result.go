package scenario

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime/debug"
	"slices"
	"time"
)

// ErrNotFound reports that no earlier step started work under the requested name.
// Find wraps it so callers can match it with errors.Is.
var ErrNotFound = errors.New("no earlier step started it")

var goValueType = reflect.TypeFor[struct{}]()

// Result holds the eventual value or error of a named work item.
type Task[T any] struct {
	work *work
	val  T // written before work.done closes; read only after work.done closes
}

type workKey struct{}

type work struct {
	scenario *Scenario
	name     string
	valType  reflect.Type
	result   any // holds *Task[T]
	done     chan struct{}
	line     *lineRecord

	status   string
	err      error
	cause    string
	causeErr error
}

type notFoundError struct {
	name string
}

func (e notFoundError) Error() string {
	return fmt.Sprintf("no earlier step started %q", e.name)
}

func (e notFoundError) Unwrap() error {
	return ErrNotFound
}

type skipError struct {
	cause string
	err   error
}

func (e *skipError) Error() string {
	return fmt.Sprintf("skipped: %q failed: %v", e.cause, e.err)
}

func (e *skipError) Unwrap() error {
	return e.err
}

type panicError struct {
	msg string
}

func (e *panicError) Error() string { return e.msg }

// Go begins named work in the background on the scenario context and returns its Result at
// once. Names are unique within a scenario.
func Go[T any](
	s *Scenario,
	name string,
	fn func(ctx context.Context) (T, error),
) (*Task[T], error) {
	return startWork(s, name, false, fn)
}

// GoOnce begins named work on the first call and returns the same Result on later calls with
// the same name and type. During Teardown it returns an existing Result and fails for a new name.
func GoOnce[T any](
	s *Scenario,
	name string,
	fn func(ctx context.Context) (T, error),
) (*Task[T], error) {
	return startWork(s, name, true, fn)
}

// Find returns the task started earlier under name. When no earlier step started
// name, it fails at once with an error wrapping ErrNotFound. When the stored type differs
// from T, it fails at once with a plain error.
func Find[T any](s *Scenario, name string) (*Task[T], error) {
	if s == nil {
		return nil, errors.New("scenario: scenario is nil")
	}
	s.mu.Lock()
	w, ok := s.works[name]
	s.mu.Unlock()
	if !ok {
		return nil, notFoundError{name: name}
	}
	res, ok := w.result.(*Task[T])
	if !ok {
		return nil, wrongTypeError[T](name, w.valType)
	}
	return res, nil
}

func wrongTypeError[T any](name string, stored reflect.Type) error {
	if stored == goValueType {
		return fmt.Errorf("%q produces no value", name)
	}
	return fmt.Errorf("%q holds %v, not %v", name, stored, reflect.TypeFor[T]())
}

// Get waits for the work to finish and returns its value. It fails at once if waiting would
// form a circle. On failed or skipped work, Get returns a skip error naming the first failure.
// On stopped work, Get returns the scenario context error.
func (r *Task[T]) Result(ctx context.Context) (T, error) {
	var zero T
	if r == nil || r.work == nil {
		return zero, errors.New("scenario: nil result")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	w := r.work
	s := w.scenario
	if caller, ok := ctx.Value(workKey{}).(*work); ok && caller != nil && caller.scenario == s {
		if err := s.enterWait(caller, w); err != nil {
			return zero, err
		}
		defer s.leaveWait(caller, w)
	}
	select {
	case <-w.done:
		return r.outcome()
	default:
	}
	select {
	case <-w.done:
		return r.outcome()
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-s.ctx.Done():
		return zero, s.ctx.Err()
	}
}

func (r *Task[T]) outcome() (T, error) {
	var zero T
	w := r.work
	switch w.status {
	case statusPassed:
		return r.val, nil
	case statusFailed:
		return zero, &skipError{cause: w.name, err: w.err}
	case statusSkipped:
		return zero, &skipError{cause: w.cause, err: w.causeErr}
	case statusStopped:
		return zero, w.scenario.ctx.Err()
	default:
		return zero, fmt.Errorf("scenario: unexpected work status %q", w.status)
	}
}

func startWork[T any](
	s *Scenario,
	name string,
	once bool,
	fn func(ctx context.Context) (T, error),
) (*Task[T], error) {
	if s == nil {
		return nil, errors.New("scenario: scenario is nil")
	}
	if name == "" {
		return nil, errors.New("scenario: work needs a name")
	}
	if !once && fn == nil {
		return nil, fmt.Errorf("scenario: work %q has no function", name)
	}

	s.mu.Lock()
	if !once && s.ending {
		s.mu.Unlock()
		return nil, errors.New("the scenario is ending")
	}
	if existing, ok := s.works[name]; ok {
		s.mu.Unlock()
		if !once {
			return nil, fmt.Errorf("%q is already started by an earlier step", name)
		}
		res, ok := existing.result.(*Task[T])
		if !ok {
			return nil, wrongTypeError[T](name, existing.valType)
		}
		return res, nil
	}
	if s.ending {
		s.mu.Unlock()
		return nil, errors.New("the scenario is ending")
	}
	if fn == nil {
		s.mu.Unlock()
		return nil, fmt.Errorf("scenario: work %q has no function", name)
	}

	started := time.Now()
	line := s.addLineLocked(kindWork, name, started)
	w := &work{
		scenario: s,
		name:     name,
		valType:  reflect.TypeFor[T](),
		done:     make(chan struct{}),
		line:     line,
		status:   statusRunning,
	}
	res := &Task[T]{work: w}
	w.result = res
	s.works[name] = w
	s.workList = append(s.workList, w)
	go runWork(w, res, started, fn)
	s.mu.Unlock()
	return res, nil
}

func runWork[T any](
	w *work,
	r *Task[T],
	started time.Time,
	fn func(ctx context.Context) (T, error),
) {
	defer close(w.done)
	s := w.scenario
	if s.ctx.Err() != nil {
		took := time.Since(started)
		s.mu.Lock()
		w.status = statusStopped
		w.line.status = statusStopped
		w.line.duration = took
		s.mu.Unlock()
		s.logger.DebugContext(s.ctx, "task ended",
			"task", w.name, "status", statusStopped, "took", took.Round(time.Millisecond))
		return
	}

	s.logger.DebugContext(s.ctx, "task started", "task", w.name)
	workCtx := context.WithValue(s.ctx, workKey{}, w)

	finalized := false
	defer func() {
		if finalized {
			return
		}
		err := fmt.Errorf("scenario: work %q exited without returning", w.name)
		took := time.Since(started)
		s.mu.Lock()
		w.status = statusFailed
		w.err = err
		w.line.status = statusFailed
		w.line.duration = took
		w.line.err = err
		s.mu.Unlock()
		s.logger.ErrorContext(
			s.ctx, "task failed",
			"task", w.name, "took", took.Round(time.Millisecond), "err", err,
		)
	}()

	val, err := invokeWork(workCtx, w.name, fn)
	took := time.Since(started)

	var status, cause string
	var causeErr, finalErr error
	switch {
	case err == nil:
		status = statusPassed
		r.val = val
	case hasPanic(err):
		status = statusFailed
		finalErr = err
	default:
		if skip, ok := allSkips(err); ok {
			status = statusSkipped
			cause = skip.cause
			causeErr = skip.err
		} else if s.ctx.Err() != nil {
			status = statusStopped
		} else {
			status = statusFailed
			finalErr = err
		}
	}

	s.mu.Lock()
	w.status = status
	w.err = finalErr
	w.cause = cause
	w.causeErr = causeErr
	w.line.status = status
	w.line.duration = took
	w.line.err = finalErr
	w.line.cause = cause
	s.mu.Unlock()
	finalized = true

	rounded := took.Round(time.Millisecond)
	switch status {
	case statusFailed:
		s.logger.ErrorContext(
			s.ctx, "task failed",
			"task", w.name, "took", rounded, "err", finalErr,
		)
	case statusSkipped:
		s.logger.DebugContext(s.ctx, "task ended",
			"task", w.name, "status", statusSkipped, "cause", cause, "took", rounded)
	default:
		s.logger.DebugContext(s.ctx, "task ended",
			"task", w.name, "status", status, "took", rounded)
	}
}

// hasPanic reports whether err holds a panic of this work. It does not look inside a skip
// error: a panic in earlier work makes this work skipped, not failed.
func hasPanic(err error) bool {
	switch e := err.(type) {
	case nil, *skipError:
		return false
	case *panicError:
		return true
	case interface{ Unwrap() []error }:
		return slices.ContainsFunc(e.Unwrap(), hasPanic)
	case interface{ Unwrap() error }:
		return hasPanic(e.Unwrap())
	}
	return false
}

// allSkips reports whether every non-nil error in err's unwrap tree is a *skipError,
// returning the first skip found.
func allSkips(err error) (*skipError, bool) {
	if err == nil {
		return nil, false
	}
	if se, ok := err.(*skipError); ok {
		return se, true
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		var first *skipError
		found := false
		for _, child := range multi.Unwrap() {
			if child == nil {
				continue
			}
			found = true
			se, ok := allSkips(child)
			if !ok {
				return nil, false
			}
			if first == nil {
				first = se
			}
		}
		return first, found
	}
	if single, ok := err.(interface{ Unwrap() error }); ok {
		inner := single.Unwrap()
		if inner == nil {
			return nil, false
		}
		return allSkips(inner)
	}
	return nil, false
}

func invokeWork[T any](
	ctx context.Context,
	name string,
	fn func(ctx context.Context) (T, error),
) (val T, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &panicError{
				msg: fmt.Sprintf("scenario: work %q panicked: %v\n%s", name, r, debug.Stack()),
			}
		}
	}()
	return fn(ctx)
}
