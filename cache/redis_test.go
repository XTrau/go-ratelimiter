package cache_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/XTrau/go-rate-limiter/cache"
	"github.com/redis/go-redis/v9"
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

func connectRedis(cfg redisConfig) (*redis.Client, error) {
	client := redis.NewClient(&redis.Options{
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

func setObject(c *cache.RedisCache, key string, obj TestObject) error {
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

func getObject(c *cache.RedisCache, key string) (TestObject, error) {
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

func TestRedisCacheSetObject(t *testing.T) {
	redisClient, err := connectRedis(redisConfig{
		Host:     "localhost",
		Port:     6379,
		Username: "default",
		Password: "",
		DB:       1,
	})

	if err != nil {
		t.Fatalf("Error on connect to Redis: %v", err.Error())
		return
	}
	defer redisClient.Close()

	redisCache := cache.NewRedisCache(redisClient)
	testKey := "test_set_object"
	testObj := TestObject{V: 5, Str: "4545"}

	if err := setObject(redisCache, testKey, testObj); err != nil {
		t.Fatalf("Error on setting key: %v", err.Error())
		return
	}

	obj, err := getObject(redisCache, testKey)
	if err != nil {
		t.Fatalf("Error on Get object by key: %v", err.Error())
		return
	}

	if obj != testObj {
		t.Fatalf("Objects not equal. Got: %v, Expected: %v", obj, testObj)
		return
	}
}

func TestLockCounter(t *testing.T) {
	redisClient, err := connectRedis(redisConfig{
		Host:     "localhost",
		Port:     6379,
		Username: "default",
		Password: "",
		DB:       1,
	})

	if err != nil {
		t.Fatalf("Error on connect to Redis: %v", err.Error())
		return
	}
	defer redisClient.Close()

	redisCache := cache.NewRedisCache(redisClient)
	testKey := "test_lock_object"

	workers := 1000
	testObj := TestObject{V: 5}
	expected := TestObject{V: testObj.V - workers}

	if err := setObject(redisCache, testKey, testObj); err != nil {
		t.Fatalf("Error on setting key: %v", err.Error())
		return
	}

	wg := sync.WaitGroup{}

	for range workers {
		wg.Go(func() {
			token, err := redisCache.Lock(context.Background(), testKey, time.Minute)
			if err != nil {
				t.Logf("Error on lock: %v", err.Error())
				return
			}
			defer redisCache.Unlock(context.Background(), testKey, token)

			obj, err := getObject(redisCache, testKey)
			if err != nil {
				t.Logf("Error on getObject: %v", err.Error())
				return
			}

			obj.V--

			if err := setObject(redisCache, testKey, obj); err != nil {
				t.Logf("Error on setObject: %v", err.Error())
				return
			}
		})
	}
	wg.Wait()

	obj, err := getObject(redisCache, testKey)
	if err != nil {
		t.Fatalf("Error on getObject: %v", err.Error())
		return
	}

	if obj != expected {
		t.Fatalf("Bad value of Object: %v, expected: %v", obj, expected)
		return
	}
}
