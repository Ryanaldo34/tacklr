package engine_test

import (
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/ryanaldo34/tacklr/sandbox/sandboxtest"
)

// recorded holds every span the tests end, through the standard SDK
// provider and the W3C propagator a host installs, which are set once,
// before they run.
var recorded = tracetest.NewSpanRecorder()

// logs holds every record the tests log through the default logger, which
// TestMain sets once, as text.
var logs = &logbook{}

// logbook is a log's text, and the waits for a line that holds a text.
type logbook struct {
	mu    sync.Mutex
	text  strings.Builder
	waits map[string]chan struct{}
}

// Write adds a record's line, and ends the waits for a text it holds.
func (l *logbook) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.text.Write(p)
	for text, seen := range l.waits {
		if strings.Contains(string(p), text) {
			close(seen)
			delete(l.waits, text)
		}
	}
	return len(p), nil
}

// logged is closed once a line that holds text is logged.
func (l *logbook) logged(text string) <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	seen := make(chan struct{})
	if strings.Contains(l.text.String(), text) {
		close(seen)
		return seen
	}
	if l.waits == nil {
		l.waits = map[string]chan struct{}{}
	}
	if w, ok := l.waits[text]; ok {
		return w
	}
	l.waits[text] = seen
	return seen
}

// String is everything logged.
func (l *logbook) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.NewTextHandler(io.MultiWriter(os.Stderr, logs), nil)))
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorded)))
	sandboxtest.Main(m)
}
