package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/zazhedho/logus"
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
	if err := config.LoadDotEnv(".env"); err != nil {
		return fmt.Errorf("load environment: %w", err)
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
	queues    []string
}

func newApp(cfg config.Config, db *gorm.DB, sqlDB *sql.DB) (*App, error) {
	return newAppWithModules(cfg, db, sqlDB, consumer.Modules())
}

func newAppWithModules(cfg config.Config, db *gorm.DB, sqlDB *sql.DB, entries []module.Entry) (*App, error) {
	a := &App{cfg: cfg, db: db, sqlDB: sqlDB, lifecycle: &module.Lifecycle{}, readiness: &module.Readiness{}}
	a.readiness.Add("database", func(ctx context.Context) error {
		if a.sqlDB == nil {
			return errors.New("database is not configured")
		}
		return a.sqlDB.PingContext(ctx)
	})
	deps := module.Deps{Config: cfg, DB: db, SQLDB: sqlDB, Lifecycle: a.lifecycle, Readiness: a.readiness}
	for _, entry := range entries {
		if entry.Register == nil {
			return nil, fmt.Errorf("consumer module %s has no register function", entry.Name)
		}
		if err := entry.Register(deps); err != nil {
			return nil, fmt.Errorf("register consumer module %s: %w", entry.Name, err)
		}
		a.queues = append(a.queues, entry.Queues...)
	}
	a.server = &http.Server{
		Addr:              cfg.Health.Addr,
		Handler:           healthHandler(a.readiness),
		ReadHeaderTimeout: 5 * time.Second,
	}
	return a, nil
}

func (a *App) run(ctx context.Context) error {
	logus.Logf(logus.LevelInfo, "worker startup; concurrency=%d queues=%s", a.cfg.Worker.Concurrency, strings.Join(a.queues, ","))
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
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.cfg.Worker.ShutdownTimeout)
	defer cancel()
	closeErr := a.lifecycle.Close(closeCtx)
	if closeErr != nil {
		logus.Logf(logus.LevelError, "shutdown hooks failed; class=shutdown_hook")
	}
	serverErr := a.server.Shutdown(closeCtx)
	return errors.Join(runErr, closeErr, serverErr)
}
