package kube

import "log/slog"

// orDiscard returns log, or a logger that prints nothing when log is nil. It lets callers and
// tests pass nil.
func orDiscard(log *slog.Logger) *slog.Logger {
	if log == nil {
		return slog.New(slog.DiscardHandler)
	}
	return log
}
