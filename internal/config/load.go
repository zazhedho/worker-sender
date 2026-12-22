package config

import (
	"time"

	"github.com/zazhedho/gokit"
)

func FromEnv() Config {
	return Config{
		App: App{
			Name:     gokit.GetEnv("APP_NAME", "worker-sender"),
			Env:      gokit.GetEnv("APP_ENV", "development"),
			Timezone: gokit.GetEnv("APP_TIMEZONE", "Asia/Jakarta"),
		},
		Database: Database{
			URL:          gokit.GetEnv("DATABASE_URL", ""),
			Host:         gokit.GetEnv("DB_HOST", ""),
			Port:         gokit.GetEnv("DB_PORT", "5432"),
			User:         gokit.GetEnv("DB_USERNAME", ""),
			Pass:         gokit.GetEnv("DB_PASS", ""),
			Name:         gokit.GetEnv("DB_NAME", ""),
			SSLMode:      gokit.GetEnv("DB_SSLMODE", "disable"),
			MaxOpenConns: gokit.GetEnv("DB_MAX_OPEN_CONNS", 25),
			MaxIdleConns: gokit.GetEnv("DB_MAX_IDLE_CONNS", 5),
		},
		RabbitMQ: RabbitMQ{URL: gokit.GetEnv("RABBITMQ_URL", "")},
		Brevo: Brevo{
			APIKey:  gokit.GetEnv("BREVO_API_KEY", ""),
			BaseURL: gokit.GetEnv("BREVO_BASE_URL", "https://api.brevo.com"),
			Timeout: gokit.GetEnv("BREVO_TIMEOUT", 15*time.Second),
		},
		Worker: Worker{
			Concurrency:     gokit.GetEnv("WORKER_CONCURRENCY", 4),
			ShutdownTimeout: gokit.GetEnv("SHUTDOWN_TIMEOUT", 60*time.Second),
		},
		Health: Health{Addr: gokit.GetEnv("HEALTH_ADDR", "0.0.0.0:8080")},
	}
}
