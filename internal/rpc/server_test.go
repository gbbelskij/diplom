package rpc_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	configplatformv1 "github.com/gbbelskij/diplom/api/gen/go/configplatform/v1"
	"github.com/gbbelskij/diplom/internal/rpc"
)

type panickingConfigService struct {
	configplatformv1.UnimplementedConfigServiceServer
}

func (panickingConfigService) Rollback(context.Context, *configplatformv1.RollbackRequest) (*configplatformv1.RollbackResponse, error) {
	panic("unexpected state")
}

func startServer(t *testing.T) *grpc.ClientConn {
	t.Helper()
	validator, err := protovalidate.New()
	require.NoError(t, err)
	srv, _ := rpc.NewServer(slog.New(slog.NewTextHandler(io.Discard, nil)), validator)
	configplatformv1.RegisterConfigServiceServer(srv, panickingConfigService{})

	lis := bufconn.Listen(1 << 20)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestServerPipeline(t *testing.T) {
	conn := startServer(t)
	client := configplatformv1.NewConfigServiceClient(conn)
	ctx := t.Context()

	_, err := client.PutConfig(ctx, &configplatformv1.PutConfigRequest{Namespace: "payments", Key: "rate-limits", Content: "{}"})
	assert.Equal(t, codes.InvalidArgument, status.Code(err), "invalid requests are rejected before the handler")

	_, err = client.PutConfig(ctx, &configplatformv1.PutConfigRequest{Namespace: "payments.prod", Key: "rate-limits", Content: "{}"})
	assert.Equal(t, codes.Unimplemented, status.Code(err), "valid requests reach the handler")

	_, err = client.Rollback(ctx, &configplatformv1.RollbackRequest{Namespace: "payments.prod", Key: "rate-limits", ToVersion: 1, ExpectedVersion: 2})
	assert.Equal(t, codes.Internal, status.Code(err), "handler panics are converted to Internal")

	health, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	require.NoError(t, err)
	assert.Equal(t, healthpb.HealthCheckResponse_SERVING, health.GetStatus())
}

func TestLoopbackTarget(t *testing.T) {
	cases := map[string]net.Addr{
		"127.0.0.1:9090": &net.TCPAddr{IP: net.IPv6unspecified, Port: 9090},
		"127.0.0.1:8080": &net.TCPAddr{IP: net.IPv4zero, Port: 8080},
		"10.0.0.7:9090":  &net.TCPAddr{IP: net.ParseIP("10.0.0.7"), Port: 9090},
	}
	for want, addr := range cases {
		assert.Equal(t, want, rpc.LoopbackTarget(addr))
	}
}
