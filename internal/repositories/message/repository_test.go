package message

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	"gorm.io/gorm"

	domainmessage "worker-sender/internal/domain/message"
	"worker-sender/internal/testutil/pgtest"
)

func TestClaimQueuedAndPublished(t *testing.T) {
	for i, status := range []string{"queued", "published"} {
		t.Run(status, func(t *testing.T) {
			db := pgtest.Open(t)
			repo := NewRepository(db)
			id := testID(i + 1)
			insertJob(t, db, id, "email", status, 0)

			job, claimed, err := repo.Claim(context.Background(), "email", id, 0, false)
			if err != nil || !claimed {
				t.Fatalf("Claim = (%+v, %t, %v), want claimed", job, claimed, err)
			}
			if job.ID != id || job.Channel != "email" || job.Type != "notification" || job.SenderID != "sender" ||
				job.Recipient != "to@example.com" || job.Subject != "" || job.Status != "processing" || job.Attempts != 1 {
				t.Fatalf("claimed job = %+v", job)
			}
		})
	}
}

func TestClaimRejectsQueuedWithAttempts(t *testing.T) {
	db := pgtest.Open(t)
	repo := NewRepository(db)
	id := testID(3)
	insertJob(t, db, id, "email", "queued", 1)

	_, claimed, err := repo.Claim(context.Background(), "email", id, 0, false)
	if err != nil || claimed {
		t.Fatalf("Claim = %t, %v, want not claimed", claimed, err)
	}
}

func TestClaimRetryNeedsMatchingAttempt(t *testing.T) {
	db := pgtest.Open(t)
	repo := NewRepository(db)
	id := testID(4)
	insertJob(t, db, id, "email", "retrying", 2)

	if _, claimed, err := repo.Claim(context.Background(), "email", id, 1, true); err != nil || claimed {
		t.Fatalf("Claim with old attempt = %t, %v, want not claimed", claimed, err)
	}
	job, claimed, err := repo.Claim(context.Background(), "email", id, 2, true)
	if err != nil || !claimed || job.Attempts != 3 || job.Status != "processing" {
		t.Fatalf("Claim with matching attempt = (%+v, %t, %v), want claimed at attempt 3", job, claimed, err)
	}
}

func TestClaimOtherChannelNotClaimed(t *testing.T) {
	db := pgtest.Open(t)
	repo := NewRepository(db)
	id := testID(5)
	insertJob(t, db, id, "email", "queued", 0)

	if _, claimed, err := repo.Claim(context.Background(), "whatsapp", id, 0, false); err != nil || claimed {
		t.Fatalf("Claim other channel = %t, %v, want not claimed", claimed, err)
	}
}

func TestClaimTerminalNotClaimedAndStatusReportsIt(t *testing.T) {
	db := pgtest.Open(t)
	repo := NewRepository(db)
	id := testID(6)
	insertJob(t, db, id, "email", "failed", 0)

	if _, claimed, err := repo.Claim(context.Background(), "email", id, 0, false); err != nil || claimed {
		t.Fatalf("Claim terminal job = %t, %v, want not claimed", claimed, err)
	}
	status, found, err := repo.Status(context.Background(), "email", id)
	if err != nil || !found || status != "failed" {
		t.Fatalf("Status = (%q, %t, %v), want failed", status, found, err)
	}
}

func TestMarkSentOnlyFromProcessing(t *testing.T) {
	db := pgtest.Open(t)
	repo := NewRepository(db)
	id := testID(7)
	insertJob(t, db, id, "email", "retrying", 2)

	err := repo.MarkSent(context.Background(), "email", id, "provider-id")
	if !errors.Is(err, domainmessage.ErrLostRace) {
		t.Fatalf("MarkSent = %v, want ErrLostRace", err)
	}
}

func TestMarkSentWithoutProviderMessageIDStoresNull(t *testing.T) {
	db := pgtest.Open(t)
	repo := NewRepository(db)
	id := testID(9)
	insertJob(t, db, id, "email", "processing", 1)

	if err := repo.MarkSent(context.Background(), "email", id, ""); err != nil {
		t.Fatal(err)
	}
	var stored sql.NullString
	if err := db.Raw(`SELECT provider_message_id FROM messages WHERE id = ?`, id).Scan(&stored).Error; err != nil {
		t.Fatal(err)
	}
	if stored.Valid {
		t.Fatalf("provider_message_id = %q, want NULL", stored.String)
	}
}

func TestMarkFailedSetsFailedAtAndTruncates(t *testing.T) {
	db := pgtest.Open(t)
	repo := NewRepository(db)
	id := testID(8)
	insertJob(t, db, id, "email", "processing", 1)
	lastError := strings.Repeat("x", 1500)

	if err := repo.MarkFailed(context.Background(), "email", id, lastError); err != nil {
		t.Fatal(err)
	}
	var stored struct {
		Status    string
		LastError sql.NullString
		FailedAt  sql.NullTime
	}
	if err := db.Raw(`SELECT status, last_error, failed_at FROM messages WHERE id = ?`, id).Scan(&stored).Error; err != nil {
		t.Fatal(err)
	}
	if stored.Status != "failed" || !stored.FailedAt.Valid || !stored.LastError.Valid || len([]rune(stored.LastError.String)) != 1000 {
		t.Fatalf("stored failure = %+v, want failed_at and 1000-rune error", stored)
	}
}

func insertJob(t *testing.T, db *gorm.DB, id, channel, status string, attempts int) {
	t.Helper()
	err := db.Exec(`INSERT INTO messages
		(id, channel, type, sender_id, recipient, subject, request_hash, status, attempts, created_at, updated_at)
		VALUES (?, ?, 'notification', 'sender', 'to@example.com', NULL, decode('00', 'hex'), ?, ?, now(), now())`,
		id, channel, status, attempts).Error
	if err != nil {
		t.Fatal(err)
	}
}

func testID(n int) string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012d", n)
}
