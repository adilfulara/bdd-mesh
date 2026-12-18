package scenario

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/adilfulara/bdd-mesh/internal/scenario/internal/retry"
)

const (
	defaultPollEvery  = 2 * time.Second
	defaultPollWithin = 2 * time.Minute
)

type pollConfig struct {
	every  time.Duration
	within time.Duration
}

// PollOption configures Scenario.Eventually.
type PollOption func(*pollConfig)

// Every sets the pause between tries. It must be above zero.
func Every(d time.Duration) PollOption { return func(c *pollConfig) { c.every = d } }

// Within sets how long Eventually keeps trying. It must be above zero.
func Within(d time.Duration) PollOption { return func(c *pollConfig) { c.within = d } }

// StopPolling marks err as final so Eventually stops retrying and returns err.
// Calling StopPolling on an error that already contains a stop error returns err unchanged.
func StopPolling(err error) error {
	if err == nil {
		return nil
	}
	var stop retry.StopError
	if errors.As(err, &stop) {
		return err
	}
	return retry.StopError{Err: err}
}

// buildPollConfig merges opts onto the poll defaults and checks the durations.
func buildPollConfig(name string, opts []PollOption) (retry.Config, error) {
	cfg := pollConfig{every: defaultPollEvery, within: defaultPollWithin}
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	if cfg.every <= 0 || cfg.within <= 0 {
		return retry.Config{}, fmt.Errorf(
			"scenario: Eventually %q needs Every and Within above zero",
			name,
		)
	}
	return retry.Config{Every: cfg.every, Within: cfg.within}, nil
}

// runPoll runs fn under retry.Poll and stops when either stepCtx or scenarioCtx ends.
// It uses context.AfterFunc so no helper goroutine waits while the check runs.
func runPoll(
	stepCtx, scenarioCtx context.Context,
	name string,
	cfg retry.Config,
	fn func(ctx context.Context, try int) error,
) (tries int, stopped bool, err error) {
	stopCtx, stopCancel := context.WithCancelCause(stepCtx)
	defer stopCancel(nil)
	if scenarioCtx.Err() != nil {
		stopCancel(context.Cause(scenarioCtx))
	} else {
		stop := context.AfterFunc(scenarioCtx, func() {
			stopCancel(context.Cause(scenarioCtx))
		})
		defer stop()
	}

	pollCtx, pollCancel := context.WithTimeout(stopCtx, cfg.Within)
	defer pollCancel()

	return retry.Poll(stopCtx, pollCtx, cfg, func(try int) error {
		return invokeCheckTry(pollCtx, name, try, fn)
	})
}

// invokeCheckTry calls one try of a check and turns a panic into a final error.
func invokeCheckTry(
	ctx context.Context,
	name string,
	try int,
	fn func(ctx context.Context, try int) error,
) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = StopPolling(&panicError{
				msg: fmt.Sprintf("scenario: check %q panicked: %v\n%s", name, r, debug.Stack()),
			})
		}
	}()
	return fn(ctx, try)
}
