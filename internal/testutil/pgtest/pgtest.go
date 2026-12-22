package pgtest

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

//go:embed schema/*.up.sql
var schemas embed.FS

func Open(t *testing.T) *gorm.DB {
	t.Helper()
	db, _ := OpenURL(t)
	return db
}

func OpenURL(t *testing.T) (*gorm.DB, string) {
	t.Helper()
	rawURL := os.Getenv("WORKER_SENDER_TEST_DATABASE_URL")
	if rawURL == "" {
		t.Skip("WORKER_SENDER_TEST_DATABASE_URL is not set")
	}

	connConfig, err := pgx.ParseConfig(rawURL)
	if err != nil {
		t.Fatalf("parse test database URL: %v", err)
	}
	admin := stdlib.OpenDB(*connConfig)
	schema := fmt.Sprintf("worker_sender_test_%x", time.Now().UnixNano())
	if _, err := admin.ExecContext(context.Background(), `CREATE SCHEMA "`+schema+`"`); err != nil {
		_ = admin.Close()
		t.Fatalf("create test schema: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(ctx, `DROP SCHEMA "`+schema+`" CASCADE`); err != nil {
			t.Errorf("drop test schema: %v", err)
		}
		if err := admin.Close(); err != nil {
			t.Errorf("close test database: %v", err)
		}
	})

	isolatedConfig := connConfig.Copy()
	if isolatedConfig.RuntimeParams == nil {
		isolatedConfig.RuntimeParams = make(map[string]string)
	}
	isolatedConfig.RuntimeParams["search_path"] = schema
	sqlDB := stdlib.OpenDB(*isolatedConfig)
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{Logger: gormlogger.Discard})
	if err != nil {
		_ = sqlDB.Close()
		t.Fatalf("open GORM test database: %v", err)
	}
	t.Cleanup(func() {
		if err := sqlDB.Close(); err != nil {
			t.Errorf("close isolated test database: %v", err)
		}
	})

	files := schemaFiles(t)
	for _, name := range files {
		contents, err := schemas.ReadFile(name)
		if err != nil {
			t.Fatalf("read schema %s: %v", filepath.Base(name), err)
		}
		if err := db.Exec(string(contents)).Error; err != nil {
			t.Fatalf("apply schema %s: %v", filepath.Base(name), err)
		}
	}

	return db, searchPathURL(rawURL, schema)
}

func schemaFiles(t *testing.T) []string {
	t.Helper()
	files, err := fs.Glob(schemas, "schema/*.up.sql")
	if err != nil {
		t.Fatalf("list schema files: %v", err)
	}
	return files
}

func searchPathURL(rawURL, schema string) string {
	parsed, err := url.Parse(rawURL)
	if err == nil && parsed.Scheme != "" {
		query := parsed.Query()
		query.Set("search_path", schema)
		parsed.RawQuery = query.Encode()
		return parsed.String()
	}
	return strings.TrimSpace(rawURL) + " search_path='" + schema + "'"
}
