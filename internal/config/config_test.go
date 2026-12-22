package config

import (
	"strings"
	"testing"
	"time"
)

func TestValidateRejectsShortShutdownTimeout(t *testing.T) {
	cfg := validConfig()
	cfg.Brevo.Timeout = 15 * time.Second
	cfg.Worker.ShutdownTimeout = 40 * time.Second

	err := cfg.Validate()
	if err == nil || !strings.Contains(err.Error(), "SHUTDOWN_TIMEOUT") {
		t.Fatalf("Validate = %v, want SHUTDOWN_TIMEOUT error", err)
	}
}

func TestDefaults(t *testing.T) {
	for _, key := range []string{"APP_ENV", "BREVO_BASE_URL", "BREVO_TIMEOUT", "WORKER_CONCURRENCY", "SHUTDOWN_TIMEOUT", "HEALTH_ADDR"} {
		t.Setenv(key, "")
	}
	cfg := FromEnv()
	if cfg.App.Env != "" || cfg.Brevo.BaseURL != "https://api.brevo.com" || cfg.Brevo.Timeout != 15*time.Second ||
		cfg.Worker.Concurrency != 4 || cfg.Worker.ShutdownTimeout != 60*time.Second || cfg.Health.Addr != "0.0.0.0:8080" {
		t.Fatalf("defaults = %+v", cfg)
	}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "APP_ENV is required") {
		t.Fatalf("Validate = %v, want APP_ENV required", err)
	}
}

func TestValidateRequiresBrevoKeyAndRabbitURL(t *testing.T) {
	cfg := validConfig()
	cfg.Brevo.APIKey = ""
	cfg.RabbitMQ.URL = ""

	err := cfg.Validate()
	if err == nil || !strings.Contains(err.Error(), "BREVO_API_KEY") || !strings.Contains(err.Error(), "RABBITMQ_URL") {
		t.Fatalf("Validate = %v, want Brevo key and RabbitMQ URL errors", err)
	}
}

func TestValidateRejectsPlaceholderSecretsOutsideDevelopment(t *testing.T) {
	cfg := validConfig()
	cfg.App.Env = "production"
	cfg.Brevo.APIKey = "change_me_before_deploy"
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "placeholder secrets") {
		t.Fatalf("Validate = %v, want placeholder secret error", err)
	}
}

func TestConfigStringRedactsSecrets(t *testing.T) {
	cfg := validConfig()
	cfg.Brevo.APIKey = "brevo-secret"
	cfg.Database.Pass = "database-secret"
	cfg.RabbitMQ.URL = "amqp://worker:rabbit-secret@localhost:5672/"

	got := cfg.String()
	for _, secret := range []string{"brevo-secret", "database-secret", "rabbit-secret"} {
		if strings.Contains(got, secret) {
			t.Errorf("Config.String leaked %q: %s", secret, got)
		}
	}
}

func validConfig() Config {
	return Config{
		App:      App{Name: "worker-test", Env: "development", Timezone: "UTC"},
		Database: Database{URL: "postgres://localhost/test?sslmode=disable", SSLMode: "disable"},
		RabbitMQ: RabbitMQ{URL: "amqp://localhost:5672/"},
		Brevo:    Brevo{APIKey: strings.Repeat("k", 32), BaseURL: "https://api.brevo.com", Timeout: 15 * time.Second},
		Worker:   Worker{Concurrency: 4, ShutdownTimeout: 60 * time.Second},
		Health:   Health{Addr: "127.0.0.1:8080"},
	}
}
