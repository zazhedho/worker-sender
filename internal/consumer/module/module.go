package module

import (
	"context"
	"database/sql"
	"errors"

	"gorm.io/gorm"

	"worker-sender/internal/config"
)

type Deps struct {
	Config    config.Config
	DB        *gorm.DB
	SQLDB     *sql.DB
	Lifecycle *Lifecycle
	Readiness *Readiness
}

type Entry struct {
	Name     string
	Queues   []string
	Register func(Deps) error
}

type Readiness struct {
	checks []readinessCheck
}

type readinessCheck struct {
	name string
	fn   func(context.Context) error
}

func (r *Readiness) Add(name string, check func(context.Context) error) {
	r.checks = append(r.checks, readinessCheck{name: name, fn: check})
}

func (r *Readiness) Check(ctx context.Context) error {
	for _, check := range r.checks {
		if check.fn == nil {
			return errors.New("readiness check " + check.name + " failed")
		}
		if err := check.fn(ctx); err != nil {
			return errors.New("readiness check " + check.name + " failed")
		}
	}
	return nil
}
