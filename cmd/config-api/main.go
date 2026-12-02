package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"buf.build/go/protovalidate"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	configplatformv1 "github.com/gbbelskij/diplom/api/gen/go/configplatform/v1"
	"github.com/gbbelskij/diplom/internal/cache/redis"
	"github.com/gbbelskij/diplom/internal/config"
	"github.com/gbbelskij/diplom/internal/configapi"
	"github.com/gbbelskij/diplom/internal/lifecycle"
	"github.com/gbbelskij/diplom/internal/observability"
	"github.com/gbbelskij/diplom/internal/rpc"
	"github.com/gbbelskij/diplom/internal/storage/postgres"
)

type settings struct {
	config.Common
	Postgres config.Postgres
	Redis    config.Redis
	GRPCAddr string `env:"GRPC_ADDR" envDefault:":9090"`
	HTTPAddr string `env:"HTTP_ADDR" envDefault:":8080"`
}

func main() {
	if err := run(); err != nil {
		slog.Error("config-api terminated", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load[settings]()
	if err != nil {
		return err
	}
	logger := observability.NewLogger(os.Stdout, cfg.LogLevel)
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := postgres.NewPool(ctx, cfg.Postgres)
	if err != nil {
		return err
	}
	defer pool.Close()

	rdb := redis.NewClient(cfg.Redis)
	defer func() { _ = rdb.Close() }()

	validator, err := protovalidate.New()
	if err != nil {
		return fmt.Errorf("create request validator: %w", err)
	}
	grpcServer, _ := rpc.NewServer(logger, validator)
	configplatformv1.RegisterConfigServiceServer(grpcServer, configapi.NewServer())

	var lc net.ListenConfig
	grpcLis, err := lc.Listen(ctx, "tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen grpc: %w", err)
	}
	httpLis, err := lc.Listen(ctx, "tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen http: %w", err)
	}
	adminLis, err := lc.Listen(ctx, "tcp", cfg.AdminAddr)
	if err != nil {
		return fmt.Errorf("listen admin: %w", err)
	}

	gatewayConn, err := grpc.NewClient(rpc.LoopbackTarget(grpcLis.Addr()), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("create gateway connection: %w", err)
	}
	defer func() { _ = gatewayConn.Close() }()
	gatewayMux := runtime.NewServeMux()
	if err := configplatformv1.RegisterConfigServiceHandler(ctx, gatewayMux, gatewayConn); err != nil {
		return fmt.Errorf("register gateway: %w", err)
	}
	gateway := &http.Server{Handler: gatewayMux, ReadHeaderTimeout: 5 * time.Second}

	admin := observability.NewAdminServer(map[string]observability.Check{
		"postgres": pool.Ping,
		"redis":    func(ctx context.Context) error { return rdb.Ping(ctx).Err() },
	})

	logger.Info("config-api listening",
		"grpc", grpcLis.Addr().String(),
		"http", httpLis.Addr().String(),
		"admin", adminLis.Addr().String())
	return lifecycle.Run(ctx, logger, cfg.ShutdownTimeout,
		lifecycle.GRPC("grpc", grpcServer, grpcLis),
		lifecycle.HTTP("gateway", gateway, httpLis),
		lifecycle.HTTP("admin", admin, adminLis),
	)
}
