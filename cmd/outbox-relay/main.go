package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/gbbelskij/diplom/internal/broker/kafka"
	"github.com/gbbelskij/diplom/internal/cache/redis"
	"github.com/gbbelskij/diplom/internal/config"
	"github.com/gbbelskij/diplom/internal/lifecycle"
	"github.com/gbbelskij/diplom/internal/observability"
	"github.com/gbbelskij/diplom/internal/storage/postgres"
)

type settings struct {
	config.Common
	Postgres config.Postgres
	Redis    config.Redis
	Kafka    config.Kafka
}

func main() {
	if err := run(); err != nil {
		slog.Error("outbox-relay terminated", "error", err)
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

	var lc net.ListenConfig
	adminLis, err := lc.Listen(ctx, "tcp", cfg.AdminAddr)
	if err != nil {
		return fmt.Errorf("listen admin: %w", err)
	}
	admin := observability.NewAdminServer(map[string]observability.Check{
		"postgres": pool.Ping,
		"redis":    func(ctx context.Context) error { return rdb.Ping(ctx).Err() },
		"kafka":    kc.Ping,
	})

	logger.Info("outbox-relay listening", "admin", adminLis.Addr().String(), "topic", cfg.Kafka.Topic)
	return lifecycle.Run(ctx, logger, cfg.ShutdownTimeout,
		lifecycle.HTTP("admin", admin, adminLis),
	)
}
