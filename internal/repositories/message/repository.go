package message

import (
	"context"
	"database/sql"

	domainmessage "worker-sender/internal/domain/message"

	"gorm.io/gorm"
)

type Repository struct{ db *gorm.DB }

func NewRepository(db *gorm.DB) *Repository { return &Repository{db: db} }

func (r *Repository) Claim(ctx context.Context, channel, jobID string, retryAttempt int, isRetry bool) (domainmessage.Job, bool, error) {
	query := `UPDATE messages
		SET status = 'processing', processing_at = now(), attempts = attempts + 1, updated_at = now()
		WHERE id = ? AND channel = ? AND status IN ('queued', 'published') AND attempts = 0
		RETURNING id, channel, type, sender_id, recipient, subject, status, attempts`
	args := []any{jobID, channel}
	if isRetry {
		query = `UPDATE messages
			SET status = 'processing', processing_at = now(), attempts = attempts + 1, updated_at = now()
			WHERE id = ? AND channel = ? AND status = 'retrying' AND attempts = ?
			RETURNING id, channel, type, sender_id, recipient, subject, status, attempts`
		args = append(args, retryAttempt)
	}

	var row struct {
		ID        string
		Channel   string
		Type      string
		SenderID  sql.NullString
		Recipient sql.NullString
		Subject   sql.NullString
		Status    string
		Attempts  int
	}
	result := r.db.WithContext(ctx).Raw(query, args...).Scan(&row)
	if result.Error != nil {
		return domainmessage.Job{}, false, result.Error
	}
	if result.RowsAffected == 0 {
		return domainmessage.Job{}, false, nil
	}
	return domainmessage.Job{
		ID: row.ID, Channel: row.Channel, Type: row.Type, SenderID: row.SenderID.String,
		Recipient: row.Recipient.String, Subject: row.Subject.String, Status: row.Status, Attempts: row.Attempts,
	}, true, nil
}

func (r *Repository) Status(ctx context.Context, channel, jobID string) (string, bool, error) {
	var row struct{ Status sql.NullString }
	result := r.db.WithContext(ctx).Raw(`SELECT status FROM messages WHERE id = ? AND channel = ?`, jobID, channel).Scan(&row)
	if result.Error != nil {
		return "", false, result.Error
	}
	if result.RowsAffected == 0 {
		return "", false, nil
	}
	return row.Status.String, true, nil
}

func (r *Repository) MarkSent(ctx context.Context, channel, jobID, providerMessageID string) error {
	var providerID any
	if providerMessageID != "" {
		providerID = providerMessageID
	}
	return r.mark(ctx, `UPDATE messages
		SET status = 'sent', provider_message_id = ?, sent_at = now(), last_error = NULL, updated_at = now()
		WHERE id = ? AND channel = ? AND status = 'processing'
		RETURNING id`, providerID, jobID, channel)
}

func (r *Repository) MarkRetrying(ctx context.Context, channel, jobID, lastError string) error {
	return r.mark(ctx, `UPDATE messages
		SET status = 'retrying', last_error = ?, updated_at = now()
		WHERE id = ? AND channel = ? AND status = 'processing'
		RETURNING id`, truncate(lastError), jobID, channel)
}

func (r *Repository) MarkFailed(ctx context.Context, channel, jobID, lastError string) error {
	return r.mark(ctx, `UPDATE messages
		SET status = 'failed', last_error = ?, failed_at = now(), updated_at = now()
		WHERE id = ? AND channel = ? AND status = 'processing'
		RETURNING id`, truncate(lastError), jobID, channel)
}

func (r *Repository) Ping(ctx context.Context) error {
	db, err := r.db.DB()
	if err != nil {
		return err
	}
	return db.PingContext(ctx)
}

func (r *Repository) mark(ctx context.Context, query string, args ...any) error {
	var row struct{ ID string }
	result := r.db.WithContext(ctx).Raw(query, args...).Scan(&row)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return domainmessage.ErrLostRace
	}
	return nil
}

func truncate(value string) string {
	if len([]rune(value)) <= 1000 {
		return value
	}
	return string([]rune(value)[:1000])
}
