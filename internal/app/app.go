package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"time"

	"gorm.io/gorm"

	"worker-sender/internal/config"
	"worker-sender/internal/consumer"
	"worker-sender/internal/consumer/module"
	"worker-sender/internal/infrastructure/database"
)

func Run(ctx context.Context, args []string) error {
	if len(args) > 0 {
		return fmt.Errorf("unexpected arguments")
	}
	cfg := config.FromEnv()
	if err := cfg.Validate(); err != nil {
		return err
	}
	db, sqlDB, err := database.Open(cfg.Database, cfg.App.Timezone)
	if err != nil {
		return err
	}
	defer func() { _ = sqlDB.Close() }()
	a, err := newApp(cfg, db, sqlDB)
	if err != nil {
		return err
	}
	return a.run(ctx)
}

type App struct {
	cfg       config.Config
	db        *gorm.DB
	sqlDB     *sql.DB
	lifecycle *module.Lifecycle
	readiness *module.Readiness
	server    *http.Server
}

func newApp(cfg config.Config, db *gorm.DB, sqlDB *sql.DB) (*App, error) {
	a := &App{cfg: cfg, db: db, sqlDB: sqlDB, lifecycle: &module.Lifecycle{}, readiness: &module.Readiness{}}
	a.readiness.Add("database", func(ctx context.Context) error {
		if a.sqlDB == nil {
			return errors.New("database is not configured")
		}
		return a.sqlDB.PingContext(ctx)
	})
	deps := module.Deps{Config: cfg, DB: db, SQLDB: sqlDB, Lifecycle: a.lifecycle, Readiness: a.readiness}
	for _, entry := range consumer.Modules() {
		if entry.Register == nil {
			return nil, fmt.Errorf("consumer module %s has no register function", entry.Name)
		}
		if err := entry.Register(deps); err != nil {
			return nil, fmt.Errorf("register consumer module %s: %w", entry.Name, err)
		}
	}
	a.server = &http.Server{
		Addr:              cfg.Health.Addr,
		Handler:           healthHandler(a.readiness),
		ReadHeaderTimeout: 5 * time.Second,
	}
	return a, nil
}

func (a *App) run(ctx context.Context) error {
	serveErr := make(chan error, 1)
	go func() { serveErr <- a.server.ListenAndServe() }()
	var runErr error
	select {
	case err := <-serveErr:
		if !errors.Is(err, http.ErrServerClosed) {
			runErr = err
		}
	case <-ctx.Done():
	}
	a.lifecycle.Drain()
	closeCtx, cancel := context.WithTimeout(context.Background(), a.cfg.Worker.ShutdownTimeout)
	defer cancel()
	closeErr := a.lifecycle.Close(closeCtx)
	serverErr := a.server.Shutdown(closeCtx)
	return errors.Join(runErr, closeErr, serverErr)
}
