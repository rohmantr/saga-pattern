package logger

import (
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/rohmantr/saga-pattern/pkg/otelx"
)

// New returns a JSON logger whose records carry trace_id/span_id from the
// context span and correlation_id/event_id from the context values.
func New(w io.Writer, level string) (*slog.Logger, error) {
	var lv slog.Level
	switch strings.ToLower(level) {
	case "", "info":
		lv = slog.LevelInfo
	case "debug":
		lv = slog.LevelDebug
	case "warn":
		lv = slog.LevelWarn
	case "error":
		lv = slog.LevelError
	default:
		return nil, fmt.Errorf("logger: unknown level %q", level)
	}
	return slog.New(otelx.NewLogHandler(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: lv}))), nil
}
