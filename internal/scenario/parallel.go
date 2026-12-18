package scenario

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
)

// Parallel runs every function concurrently, waits for all of them to finish, and joins their
// errors in argument order. A panic or Goexit in any function becomes that call's error.
func Parallel(ctx context.Context, fns ...func(ctx context.Context) error) error {
	if len(fns) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	errs := make([]error, len(fns))
	var wg sync.WaitGroup
	for i, fn := range fns {
		if fn == nil {
			continue
		}
		wg.Go(func() {
			invokeParallel(ctx, fn, &errs[i])
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

func invokeParallel(ctx context.Context, fn func(context.Context) error, dst *error) {
	completed := false
	defer func() {
		if r := recover(); r != nil {
			*dst = &panicError{
				msg: fmt.Sprintf("scenario: parallel call panicked: %v\n%s", r, debug.Stack()),
			}
			return
		}
		if !completed {
			*dst = &panicError{msg: "scenario: parallel call exited without returning"}
		}
	}()
	err := fn(ctx)
	completed = true
	*dst = err
}
