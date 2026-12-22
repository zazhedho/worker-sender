package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"gorm.io/gorm"

	"worker-sender/internal/config"
	consumeremail "worker-sender/internal/consumer/email"
	"worker-sender/internal/consumer/module"
	"worker-sender/internal/testutil/amqptest"
	"worker-sender/internal/testutil/pgtest"
)

func TestE2ESent(t *testing.T) {
	var calls atomic.Int32
	server := brevoServer(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"messageId":"<sent@smtp-relay>"}`)
	})
	app, db, rawRabbit := setupE2E(t, server)
	id := e2eID(1)
	insertE2EJob(t, db, id, "queued", 0)
	publishE2E(t, rawRabbit, payloadFor(id, time.Now().UTC()))
	row := waitE2EStatus(t, db, id, "sent")
	if row.ProviderMessageID.String != "<sent@smtp-relay>" || calls.Load() != 1 {
		t.Fatalf("row=%+v Brevo calls=%d", row, calls.Load())
	}
	stopE2E(t, app)
}

func TestE2ESentWithoutMessageIDStoresNull(t *testing.T) {
	for i, response := range []string{`{}`, `{"messageId":42}`} {
		t.Run(fmt.Sprintf("response-%d", i), func(t *testing.T) {
			server := brevoServer(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusCreated)
				_, _ = io.WriteString(w, response)
			})
			app, db, rawRabbit := setupE2E(t, server)
			id := e2eID(10 + i)
			insertE2EJob(t, db, id, "queued", 0)
			publishE2E(t, rawRabbit, payloadFor(id, time.Now().UTC()))
			row := waitE2EStatus(t, db, id, "sent")
			if row.ProviderMessageID.Valid {
				t.Fatalf("provider_message_id = %q, want NULL", row.ProviderMessageID.String)
			}
			stopE2E(t, app)
		})
	}
}

func TestE2ERetryThenSent(t *testing.T) {
	var calls atomic.Int32
	server := brevoServer(t, func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"message":"temporary failure"}`)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"messageId":"<retried@smtp-relay>"}`)
	})
	app, db, rawRabbit := setupE2E(t, server)
	id := e2eID(2)
	insertE2EJob(t, db, id, "queued", 0)
	publishE2E(t, rawRabbit, payloadFor(id, time.Now().UTC()))
	retrying := waitE2EStatus(t, db, id, "retrying")
	if retrying.Attempts != 1 {
		t.Fatalf("retrying attempts = %d, want 1", retrying.Attempts)
	}
	sent := waitE2EStatus(t, db, id, "sent")
	if sent.Attempts != 2 || calls.Load() != 2 {
		t.Fatalf("sent row=%+v Brevo calls=%d", sent, calls.Load())
	}
	stopE2E(t, app)
}

func TestE2EPermanentFailed(t *testing.T) {
	var calls atomic.Int32
	server := brevoServer(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"message":"invalid recipient person@example.com"}`)
	})
	app, db, rawRabbit := setupE2E(t, server)
	id := e2eID(3)
	insertE2EJob(t, db, id, "queued", 0)
	publishE2E(t, rawRabbit, payloadFor(id, time.Now().UTC()))
	row := waitE2EStatus(t, db, id, "failed")
	if calls.Load() != 1 || row.LastError.String == "" || containsFold(row.LastError.String, "person@example.com") {
		t.Fatalf("row=%+v Brevo calls=%d", row, calls.Load())
	}
	stopE2E(t, app)
}

func TestE2EDuplicateAfterSent(t *testing.T) {
	var calls atomic.Int32
	server := brevoServer(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"messageId":"<one-send@smtp-relay>"}`)
	})
	app, db, rawRabbit := setupE2E(t, server)
	id := e2eID(4)
	body := payloadFor(id, time.Now().UTC())
	insertE2EJob(t, db, id, "queued", 0)
	publishE2E(t, rawRabbit, body)
	waitE2EStatus(t, db, id, "sent")
	publishE2E(t, rawRabbit, body)
	waitQueueDepth(t, rawRabbit, "message.email", 0)
	stopE2E(t, app)
	if calls.Load() != 1 || queueDepth(t, rawRabbit, "message.email.dlq") != 0 {
		t.Fatalf("Brevo calls=%d DLQ depth=%d", calls.Load(), queueDepth(t, rawRabbit, "message.email.dlq"))
	}
}

func TestE2EProcessingGoesToDLQ(t *testing.T) {
	server := brevoServer(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusCreated) })
	app, db, rawRabbit := setupE2E(t, server)
	id := e2eID(5)
	insertE2EJob(t, db, id, "processing", 1)
	publishE2E(t, rawRabbit, payloadFor(id, time.Now().UTC()))
	waitQueueDepth(t, rawRabbit, "message.email.dlq", 1)
	row := readE2EJob(t, db, id)
	if row.Status != "processing" {
		t.Fatalf("job status = %q, want processing unchanged", row.Status)
	}
	stopE2E(t, app)
}

func TestE2EShutdownFinishesInFlight(t *testing.T) {
	started := make(chan struct{})
	var calls atomic.Int32
	server := brevoServer(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		close(started)
		time.Sleep(2 * time.Second)
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"messageId":"<shutdown@smtp-relay>"}`)
	})
	app, db, rawRabbit := setupE2E(t, server)
	id := e2eID(6)
	insertE2EJob(t, db, id, "queued", 0)
	publishE2E(t, rawRabbit, payloadFor(id, time.Now().UTC()))
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("Brevo request did not start")
	}
	stopE2E(t, app)
	row := readE2EJob(t, db, id)
	if row.Status != "sent" || calls.Load() != 1 || row.ProviderMessageID.String != "<shutdown@smtp-relay>" {
		t.Fatalf("row=%+v Brevo calls=%d", row, calls.Load())
	}
}

type e2eApp struct {
	app    *App
	cancel context.CancelFunc
	done   chan error
}

func setupE2E(t *testing.T, server *httptest.Server) (*e2eApp, *gorm.DB, string) {
	t.Helper()
	if os.Getenv("WORKER_SENDER_TEST_DATABASE_URL") == "" || os.Getenv("WORKER_SENDER_TEST_RABBITMQ_URL") == "" {
		t.Skip("worker-sender database and RabbitMQ test URLs are required")
	}
	rawRabbit := amqptest.URL(t)
	amqptest.Declare(t, "message.email", "message.email.v1")
	amqptest.Purge(t, "message.email", "message.email.dlq")
	db, databaseURL := pgtest.OpenURL(t)
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		App:      config.App{Name: "worker-sender", Env: "test", Timezone: "UTC"},
		Database: config.Database{URL: databaseURL},
		RabbitMQ: config.RabbitMQ{URL: rawRabbit},
		Brevo:    config.Brevo{APIKey: "test-key", BaseURL: server.URL, Timeout: 5 * time.Second},
		Worker:   config.Worker{Concurrency: 1, ShutdownTimeout: 60 * time.Second},
		Health:   config.Health{Addr: "127.0.0.1:0"},
	}
	a, err := newAppWithModules(cfg, db, sqlDB, []module.Entry{{
		Name: "email", Queues: []string{"message.email", "message.email.retry.1s"}, Register: consumeremail.RegisterWithRetryDelays(time.Second),
	}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.run(ctx) }()
	run := &e2eApp{app: a, cancel: cancel, done: done}
	t.Cleanup(func() { stopE2E(t, run) })
	waitE2EReady(t, a)
	return run, db, rawRabbit
}

func brevoServer(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server
}

func waitE2EReady(t *testing.T, a *App) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if err := a.readiness.Check(context.Background()); err == nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("app did not become ready")
}

func stopE2E(t *testing.T, run *e2eApp) {
	t.Helper()
	if run == nil || run.done == nil {
		return
	}
	run.cancel()
	select {
	case err := <-run.done:
		if err != nil {
			t.Errorf("app shutdown: %v", err)
		}
		run.done = nil
	case <-time.After(10 * time.Second):
		t.Fatal("app did not shut down")
	}
}

func insertE2EJob(t *testing.T, db *gorm.DB, id, status string, attempts int) {
	t.Helper()
	err := db.Exec(`INSERT INTO messages
		(id, channel, type, sender_id, recipient, subject, request_hash, status, attempts, created_at, updated_at)
		VALUES (?, 'email', 'otp', 'sender', 'person@example.com', 'subject', decode('00', 'hex'), ?, ?, now(), now())`,
		id, status, attempts).Error
	if err != nil {
		t.Fatal(err)
	}
}

func publishE2E(t *testing.T, rawRabbit string, body []byte) {
	t.Helper()
	var envelope struct {
		JobID string `json:"job_id"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatal(err)
	}
	conn, err := amqp.Dial(rawRabbit)
	if err != nil {
		t.Fatal(err)
	}
	channel, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		t.Fatal(err)
	}
	defer func() {
		_ = channel.Close()
		_ = conn.Close()
	}()
	if err := channel.Publish("messages", "message.email.v1", false, false, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent, MessageId: envelope.JobID, Body: body,
	}); err != nil {
		t.Fatal(err)
	}
}

type e2eRow struct {
	Status            string
	Attempts          int
	LastError         sql.NullString
	ProviderMessageID sql.NullString
}

func waitE2EStatus(t *testing.T, db *gorm.DB, id, status string) e2eRow {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		row := readE2EJob(t, db, id)
		if row.Status == status {
			return row
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("job %s did not reach %s", id, status)
	return e2eRow{}
}

func readE2EJob(t *testing.T, db *gorm.DB, id string) e2eRow {
	t.Helper()
	var row e2eRow
	if err := db.Raw(`SELECT status, attempts, last_error, provider_message_id FROM messages WHERE id = ?`, id).Scan(&row).Error; err != nil {
		t.Fatal(err)
	}
	return row
}

func waitQueueDepth(t *testing.T, rawRabbit, queue string, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if queueDepth(t, rawRabbit, queue) == want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("queue %s did not reach depth %d", queue, want)
}

func queueDepth(t *testing.T, rawRabbit, queue string) int {
	t.Helper()
	conn, err := amqp.Dial(rawRabbit)
	if err != nil {
		t.Fatal(err)
	}
	channel, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		t.Fatal(err)
	}
	defer func() {
		_ = channel.Close()
		_ = conn.Close()
	}()
	info, err := channel.QueueDeclarePassive(queue, true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	return info.Messages
}

func payloadFor(id string, createdAt time.Time) []byte {
	payload := map[string]any{
		"schema_version": 1, "job_id": id, "channel": "email", "type": "otp",
		"from": map[string]string{"email": "sender@example.com", "name": "Sender"}, "to": "person@example.com",
		"reply_to": nil, "subject": "Code", "text_body": "Code: 123456", "html_body": "<p>Code</p>",
		"attachments": []any{}, "app_name": "Example", "created_at": createdAt,
	}
	body, _ := json.Marshal(payload)
	return body
}

func e2eID(n int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", n) }

func containsFold(value, target string) bool {
	return strings.Contains(strings.ToLower(value), strings.ToLower(target))
}
