package lifecycle_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/gbbelskij/diplom/internal/lifecycle"
)

func listen(t *testing.T) net.Listener {
	t.Helper()
	var lc net.ListenConfig
	lis, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	return lis
}

func waitServing(t *testing.T, addr string) {
	t.Helper()
	require.Eventually(t, func() bool {
		var d net.Dialer
		conn, err := d.DialContext(t.Context(), "tcp", addr)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return true
	}, 5*time.Second, 10*time.Millisecond)
}

func TestRunStopsAllComponentsOnCancel(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	httpLis := listen(t)
	grpcLis := listen(t)
	httpSrv := &http.Server{Handler: http.NotFoundHandler(), ReadHeaderTimeout: time.Second}
	grpcSrv := grpc.NewServer()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- lifecycle.Run(ctx, logger, 5*time.Second,
			lifecycle.HTTP("http", httpSrv, httpLis),
			lifecycle.GRPC("grpc", grpcSrv, grpcLis),
		)
	}()
	waitServing(t, httpLis.Addr().String())
	waitServing(t, grpcLis.Addr().String())

	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}

	var d net.Dialer
	_, err := d.DialContext(t.Context(), "tcp", httpLis.Addr().String())
	assert.Error(t, err, "http listener must be closed after shutdown")
}

func TestRunPropagatesComponentFailure(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	httpLis := listen(t)
	httpSrv := &http.Server{Handler: http.NotFoundHandler(), ReadHeaderTimeout: time.Second}
	boom := errors.New("boom")
	stopped := make(chan struct{})

	err := lifecycle.Run(t.Context(), logger, 5*time.Second,
		lifecycle.HTTP("http", httpSrv, httpLis),
		lifecycle.Component{
			Name:  "worker",
			Start: func(context.Context) error { return boom },
			Stop: func(context.Context) error {
				close(stopped)
				return nil
			},
		},
	)
	require.ErrorIs(t, err, boom)
	assert.Contains(t, err.Error(), "worker")
	select {
	case <-stopped:
	default:
		t.Fatal("failed component must still be stopped")
	}
}
