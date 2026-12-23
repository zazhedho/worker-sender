package config

import (
	"errors"
	"net/url"
	"strconv"
	"strings"
	"time"
)

func (c Config) Validate() error {
	problems := validateApp(c)
	problems = append(problems, validateDatabase(c)...)
	problems = append(problems, validateRabbitMQ(c)...)
	problems = append(problems, validateBrevo(c)...)
	problems = append(problems, validateWorker(c)...)
	problems = append(problems, validateHealth(c)...)
	problems = append(problems, validateSecrets(c)...)
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}

func validateApp(c Config) []string {
	var problems []string
	if strings.TrimSpace(c.App.Env) == "" {
		problems = append(problems, "APP_ENV is required")
	}
	return problems
}

func validateDatabase(c Config) []string {
	var problems []string
	if c.Database.URL == "" {
		for key, value := range map[string]string{
			"DB_HOST": c.Database.Host, "DB_PORT": c.Database.Port,
			"DB_USERNAME": c.Database.User, "DB_NAME": c.Database.Name,
		} {
			if strings.TrimSpace(value) == "" {
				problems = append(problems, key+" is required when DATABASE_URL is empty")
			}
		}
	}
	if c.Database.URL == "" && c.Database.Port != "" && !validPort(c.Database.Port) {
		problems = append(problems, "DB_PORT must be a number between 1 and 65535")
	}
	return problems
}

func validateRabbitMQ(c Config) []string {
	var problems []string
	if c.RabbitMQ.URL == "" {
		problems = append(problems, "RABBITMQ_URL is required")
	} else if !validURL(c.RabbitMQ.URL, "amqp", "amqps") {
		problems = append(problems, "RABBITMQ_URL must be an AMQP URL")
	}
	return problems
}

func validateBrevo(c Config) []string {
	var problems []string
	if strings.TrimSpace(c.Brevo.APIKey) == "" {
		problems = append(problems, "BREVO_API_KEY is required")
	}
	if !validURL(c.Brevo.BaseURL, "http", "https") {
		problems = append(problems, "BREVO_BASE_URL must be an HTTP URL")
	}
	if c.Brevo.Timeout <= 0 {
		problems = append(problems, "BREVO_TIMEOUT must be greater than zero")
	}
	return problems
}

func validateWorker(c Config) []string {
	var problems []string
	if c.Worker.Concurrency <= 0 {
		problems = append(problems, "WORKER_CONCURRENCY must be greater than zero")
	}
	if c.Worker.ShutdownTimeout < c.Brevo.Timeout+35*time.Second {
		problems = append(problems, "SHUTDOWN_TIMEOUT must be at least BREVO_TIMEOUT + 30s + 5s")
	}
	return problems
}

func validateHealth(c Config) []string {
	var problems []string
	if c.Health.Addr == "" {
		problems = append(problems, "HEALTH_ADDR is required")
	}
	return problems
}

func validateSecrets(c Config) []string {
	var problems []string
	if c.App.Env != "development" && c.hasPlaceholderSecrets() {
		problems = append(problems, "placeholder secrets are not allowed outside development")
	}
	return problems
}

func validURL(raw string, schemes ...string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" {
		return false
	}
	for _, scheme := range schemes {
		if u.Scheme == scheme {
			return true
		}
	}
	return false
}

func hasPlaceholder(values ...string) bool {
	const prefixes = "changeme change_me change-me your_ replace-me"
	for _, value := range values {
		value = strings.ToLower(strings.TrimSpace(value))
		for _, prefix := range strings.Fields(prefixes) {
			if strings.HasPrefix(value, prefix) {
				return true
			}
		}
	}
	return false
}

func (c Config) hasPlaceholderSecrets() bool {
	values := []string{c.Brevo.APIKey, c.Database.Pass}
	for _, raw := range []string{c.Database.URL, c.RabbitMQ.URL} {
		parsed, err := url.Parse(raw)
		if err == nil && parsed.User != nil {
			if password, ok := parsed.User.Password(); ok {
				values = append(values, password)
			}
		}
	}
	return hasPlaceholder(values...)
}

func validPort(raw string) bool {
	port, err := strconv.Atoi(raw)
	return err == nil && port > 0 && port <= 65535
}
