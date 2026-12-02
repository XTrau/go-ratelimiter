package redis_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/XTrau/go-ratelimiter/storage/redis"
	"github.com/XTrau/go-ratelimiter/storage/tests"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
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

type TestObject struct {
	V   int       `json:"value"`
	Str string    `json:"str"`
	Dt  time.Time `json:"datetime"`
}

func setObject(c *redis.RedisStorage, key string, obj TestObject) error {
	b, err := json.Marshal(obj)
	if err != nil {
		return err
	}

	err = c.Set(context.Background(), key, string(b), time.Minute*5)
	if err != nil {
		return err
	}

	return nil
}

func getObject(c *redis.RedisStorage, key string) (TestObject, error) {
	v, err := c.Get(context.Background(), key)
	if err != nil {
		return TestObject{}, err
	}

	var obj TestObject
	if err := json.Unmarshal([]byte(v), &obj); err != nil {
		return TestObject{}, err
	}

	return obj, nil
}

func TestRedisStorage(t *testing.T) {
	redisClient, err := connectRedis(redisConfig{
		Host:     "localhost",
		Port:     6379,
		Username: "default",
		Password: "",
		DB:       1,
	})
	if err != nil {
		t.Skipf("Error on connect to redis: %v", err.Error())
	}
	defer redisClient.Close()

	t.Log("Clearing redis db...")
	err = redisClient.FlushDB(t.Context()).Err()
	if err != nil {
		t.Skipf("Error on clearing redis db: %v", err.Error())
	}
	t.Log("DB Cleared!")

	s := redis.NewStorage(redisClient)
	tests.TestStorage(t, s)
}

func TestLockCounter(t *testing.T) {
	redisClient, err := connectRedis(redisConfig{
		Host:     "localhost",
		Port:     6379,
		Username: "default",
		Password: "",
		DB:       1,
	})

	require.NoError(t, err)
	defer redisClient.Close()

	redisCache := redis.NewStorage(redisClient)
	testKey := "test_lock_object"

	workers := 1000
	testObj := TestObject{V: 5}
	expected := TestObject{V: testObj.V - workers}

	err = setObject(redisCache, testKey, testObj)
	require.NoError(t, err)

	wg := sync.WaitGroup{}

	for range workers {
		wg.Go(func() {
			token, err := redisCache.Lock(context.Background(), testKey, time.Minute)
			require.NoError(t, err)
			defer redisCache.Unlock(context.Background(), testKey, token)

			obj, err := getObject(redisCache, testKey)
			require.NoError(t, err)

			obj.V--

			err = setObject(redisCache, testKey, obj)
			require.NoError(t, err)
		})
	}
	wg.Wait()

	obj, err := getObject(redisCache, testKey)
	require.NoError(t, err)

	require.Equal(t, expected, obj)
}
