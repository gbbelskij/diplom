package config_test

import (
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gbbelskij/diplom/internal/config"
)

type settings struct {
	config.Common
	Postgres config.Postgres
	Kafka    config.Kafka
}

func TestLoadAppliesDefaults(t *testing.T) {
	t.Setenv("POSTGRES_DSN", "postgres://localhost/config_platform")
	t.Setenv("KAFKA_BROKERS", "kafka-0:9092,kafka-1:9092")

	cfg, err := config.Load[settings]()
	require.NoError(t, err)

	assert.Equal(t, slog.LevelInfo, cfg.LogLevel)
	assert.Equal(t, ":8081", cfg.AdminAddr)
	assert.Equal(t, 15*time.Second, cfg.ShutdownTimeout)
	assert.EqualValues(t, 10, cfg.Postgres.MaxConns)
	assert.Equal(t, []string{"kafka-0:9092", "kafka-1:9092"}, cfg.Kafka.Brokers)
	assert.Equal(t, "config.events", cfg.Kafka.Topic)
}

func TestLoadOverrides(t *testing.T) {
	t.Setenv("POSTGRES_DSN", "postgres://localhost/config_platform")
	t.Setenv("KAFKA_BROKERS", "kafka:9092")
	t.Setenv("LOG_LEVEL", "debug")
	t.Setenv("SHUTDOWN_TIMEOUT", "3s")
	t.Setenv("KAFKA_TOPIC", "config.events.test")

	cfg, err := config.Load[settings]()
	require.NoError(t, err)

	assert.Equal(t, slog.LevelDebug, cfg.LogLevel)
	assert.Equal(t, 3*time.Second, cfg.ShutdownTimeout)
	assert.Equal(t, "config.events.test", cfg.Kafka.Topic)
}

func TestLoadRequiresConnections(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", "kafka:9092")

	_, err := config.Load[settings]()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "POSTGRES_DSN")
}
