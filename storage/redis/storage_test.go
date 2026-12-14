package redis_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/XTrau/go-ratelimiter/storage/redis"
	"github.com/XTrau/go-ratelimiter/storage/tests"
	goredis "github.com/redis/go-redis/v9"
)

type redisConfig struct {
	Host     string
	Port     int
	Username string
	Password string
	DB       int
}

func getAddress(host string, port int) string {
	return fmt.Sprintf("%v:%v", host, port)
}

func connectRedis(cfg redisConfig) (*goredis.Client, error) {
	client := goredis.NewClient(&goredis.Options{
		Addr:     getAddress(cfg.Host, cfg.Port),
		Username: cfg.Username,
		Password: cfg.Password,
		DB:       cfg.DB,
	})

	pingCtx, cancel := context.WithTimeout(context.Background(), time.Second*10)
	defer cancel()

	if err := client.Ping(pingCtx).Err(); err != nil {
		return nil, err
	}

	return client, nil
}

func getClearedRedis(ctx context.Context) (*goredis.Client, error) {
	redisClient, err := connectRedis(redisConfig{
		Host:     "localhost",
		Port:     6379,
		Username: "default",
		Password: "",
		DB:       7,
	})

	if err != nil {
		return nil, err
	}

	err = redisClient.FlushDB(ctx).Err()
	if err != nil {
		return nil, err
	}
	return redisClient, nil
}

func TestRedisStorage(t *testing.T) {
	redisClient, err := getClearedRedis(t.Context())
	if err != nil {
		t.Skipf("Error on getting redis: %v. Test skipped.", err.Error())
		return
	}

	s := redis.NewStorage(redisClient)
	tests.TestStorage(t, s)
}
