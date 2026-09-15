package mcp

import (
	"context"
	"os"
	"sync"
	"testing"

	"github.com/ishanphadke/agentworker/internal/mcp/mcptest"
	"github.com/ishanphadke/agentworker/internal/observability"
)

// TestMain turns this test binary into the fake MCP server when it is
// started with mcptest.Arg, which is how the client tests get a real
// stdio server to mount without a second binary on disk.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == mcptest.Arg {
		mcptest.Main(os.Args[2:])
	}
	os.Exit(m.Run())
}

// fakeServer is the configuration that mounts this test binary as the
// fake server.
func fakeServer() Server {
	return Server{Command: os.Args[0], Args: []string{mcptest.Arg}}
}

// spanLog is an in-memory Recorder that holds every span to the same
// standard the SQLite one does, since a span that fails Validate is the
// one a real run would refuse to record.
type spanLog struct {
	mu    sync.Mutex
	spans []observability.Span
}

func (l *spanLog) Record(_ context.Context, span observability.Span) (observability.Span, error) {
	if err := span.Validate(); err != nil {
		return observability.Span{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	span.Seq = len(l.spans)
	l.spans = append(l.spans, span)
	return span, nil
}

func (l *spanLog) all() []observability.Span {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]observability.Span(nil), l.spans...)
}

// syncBuffer is a bytes.Buffer a server process may write to from the
// copier goroutine exec starts while the test reads it.
type syncBuffer struct {
	mu sync.Mutex
	b  []byte
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.b = append(b.b, p...)
	return len(p), nil
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.b)
}
