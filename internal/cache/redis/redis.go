package redis

import (
	goredis "github.com/redis/go-redis/v9"

	"github.com/gbbelskij/diplom/internal/config"
)

func NewClient(cfg config.Redis) *goredis.Client {
	return goredis.NewClient(&goredis.Options{
		Addr:     cfg.Addr,
		Password: cfg.Password,
		DB:       cfg.DB,
	})
}
