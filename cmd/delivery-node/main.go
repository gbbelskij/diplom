package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"buf.build/go/protovalidate"

	configplatformv1 "github.com/gbbelskij/diplom/api/gen/go/configplatform/v1"
	"github.com/gbbelskij/diplom/internal/broker/kafka"
	"github.com/gbbelskij/diplom/internal/cache/redis"
	"github.com/gbbelskij/diplom/internal/config"
	"github.com/gbbelskij/diplom/internal/delivery"
	"github.com/gbbelskij/diplom/internal/lifecycle"
	"github.com/gbbelskij/diplom/internal/observability"
	"github.com/gbbelskij/diplom/internal/rpc"
	"github.com/gbbelskij/diplom/internal/storage/postgres"
)

type settings struct {
	config.Common
	Postgres config.Postgres
	Redis    config.Redis
	Kafka    config.Kafka
	GRPCAddr string `env:"GRPC_ADDR" envDefault:":9090"`
}

func main() {
	if err := run(); err != nil {
		slog.Error("delivery-node terminated", "error", err)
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

	kc, err := kafka.NewClient(cfg.Kafka)
	if err != nil {
		return err
	}
	defer kc.Close()

	validator, err := protovalidate.New()
	if err != nil {
		return fmt.Errorf("create request validator: %w", err)
	}
	grpcServer, _ := rpc.NewServer(logger, validator)
	configplatformv1.RegisterWatchServiceServer(grpcServer, delivery.NewServer())

	var lc net.ListenConfig
	grpcLis, err := lc.Listen(ctx, "tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen grpc: %w", err)
	}
	adminLis, err := lc.Listen(ctx, "tcp", cfg.AdminAddr)
	if err != nil {
		return fmt.Errorf("listen admin: %w", err)
	}
	admin := observability.NewAdminServer(map[string]observability.Check{
		"postgres": pool.Ping,
		"redis":    func(ctx context.Context) error { return rdb.Ping(ctx).Err() },
		"kafka":    kc.Ping,
	})

	logger.Info("delivery-node listening", "grpc", grpcLis.Addr().String(), "admin", adminLis.Addr().String())
	return lifecycle.Run(ctx, logger, cfg.ShutdownTimeout,
		lifecycle.GRPC("grpc", grpcServer, grpcLis),
		lifecycle.HTTP("admin", admin, adminLis),
	)
}
