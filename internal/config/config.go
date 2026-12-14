package config

import (
	"os"
	"strconv"
)

type Config struct {
	Port, DatabaseURL, RedisAddr, RabbitURL string
	RateLimitPerMinute                      int
}

func Load() Config {
	limit, err := strconv.Atoi(env("RATE_LIMIT_PER_MINUTE", "60"))
	if err != nil || limit < 1 {
		limit = 60
	}
	return Config{Port: env("PORT", "8080"), DatabaseURL: env("DATABASE_URL", "postgres://cpaas:cpaas@localhost:5432/cpaas?sslmode=disable"), RedisAddr: env("REDIS_ADDR", "localhost:6379"), RabbitURL: env("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/"), RateLimitPerMinute: limit}
}
func env(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
