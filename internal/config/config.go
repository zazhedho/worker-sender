package config

import (
	"fmt"
	"strings"
	"time"
)

type Config struct {
	App      App
	Database Database
	RabbitMQ RabbitMQ
	Brevo    Brevo
	Worker   Worker
	Health   Health
}

type App struct{ Name, Env, Timezone string }

type Database struct {
	URL, Host, Port, User, Pass, Name, SSLMode string
	MaxOpenConns, MaxIdleConns                 int
}

type RabbitMQ struct{ URL string }

type Brevo struct {
	APIKey, BaseURL string
	Timeout         time.Duration
}

type Worker struct {
	Concurrency     int
	ShutdownTimeout time.Duration
}

type Health struct{ Addr string }

func (d Database) DSN(timezone string) string {
	if d.URL != "" {
		return d.URL
	}
	var b strings.Builder
	for i, value := range [][2]string{
		{"host", d.Host}, {"port", d.Port}, {"user", d.User}, {"password", d.Pass},
		{"dbname", d.Name}, {"sslmode", d.SSLMode}, {"TimeZone", timezone},
	} {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(value[0] + "='" + dsnEscaper.Replace(value[1]) + "'")
	}
	return b.String()
}

var dsnEscaper = strings.NewReplacer(`\`, `\\`, `'`, `\'`)

func (d Database) String() string {
	return fmt.Sprintf("Database{URL:%s Host:%q Port:%q User:%q Pass:%s Name:%q SSLMode:%q}",
		redact(d.URL), d.Host, d.Port, d.User, redact(d.Pass), d.Name, d.SSLMode)
}

func (c Config) String() string {
	return fmt.Sprintf("Config{App:%+v Database:%s RabbitMQ:%s Brevo:{APIKey:%s BaseURL:%q Timeout:%s} Worker:%+v Health:%+v}",
		c.App, c.Database, redact(c.RabbitMQ.URL), redact(c.Brevo.APIKey), c.Brevo.BaseURL, c.Brevo.Timeout, c.Worker, c.Health)
}

func (c Config) GoString() string   { return c.String() }
func (d Database) GoString() string { return d.String() }

func redact(value string) string {
	if strings.TrimSpace(value) == "" {
		return "unset"
	}
	return "set"
}
