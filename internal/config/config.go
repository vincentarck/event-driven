package config

import (
	"os"
)

type Config struct {
	DBDSN       string
	RabbitURL   string
	HTTPAddr    string
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func Load() Config {
	return Config{
		DBDSN:     getenv("DB_DSN", "postgres://edw:edwpass@postgres:5432/edw?sslmode=disable"),
		RabbitURL: getenv("RABBITMQ_URL", "amqp://edw:edwpass@rabbitmq:5672/"),
		HTTPAddr:  getenv("HTTP_ADDR", ":8080"),
	}
}
