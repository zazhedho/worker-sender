package email

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/mail"
	"strings"
	"time"
	"unicode/utf8"
)

const maxDecodedAttachments = 10 << 20

type PayloadV1 struct {
	SchemaVersion int          `json:"schema_version"`
	JobID         string       `json:"job_id"`
	Channel       string       `json:"channel"`
	Type          string       `json:"type"`
	From          Address      `json:"from"`
	To            string       `json:"to"`
	ReplyTo       *string      `json:"reply_to"`
	Subject       string       `json:"subject"`
	TextBody      string       `json:"text_body"`
	HTMLBody      string       `json:"html_body"`
	Attachments   []Attachment `json:"attachments"`
	AppName       string       `json:"app_name"`
	CreatedAt     time.Time    `json:"created_at"`
}

type Address struct {
	Email string `json:"email"`
	Name  string `json:"name"`
}

type Attachment struct {
	Name          string `json:"name"`
	ContentBase64 string `json:"content_base64"`
}

func DecodePayloadV1(raw []byte) (PayloadV1, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return PayloadV1{}, errors.New("invalid payload")
	}
	for _, key := range []string{"schema_version", "job_id", "channel", "type", "from", "to", "reply_to", "subject", "text_body", "html_body", "attachments", "app_name", "created_at"} {
		if _, ok := fields[key]; !ok {
			return PayloadV1{}, fmt.Errorf("missing field %s", key)
		}
	}
	if err := validateNestedRequired(fields); err != nil {
		return PayloadV1{}, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var payload PayloadV1
	if err := decoder.Decode(&payload); err != nil {
		return PayloadV1{}, errors.New("invalid payload")
	}
	if decoder.Decode(&struct{}{}) != io.EOF {
		return PayloadV1{}, errors.New("invalid payload")
	}
	if err := payload.Validate(); err != nil {
		return PayloadV1{}, err
	}
	return payload, nil
}

func validateNestedRequired(fields map[string]json.RawMessage) error {
	if err := validateSenderRequired(fields["from"]); err != nil {
		return err
	}
	return validateAttachmentsRequired(fields["attachments"])
}

func validateSenderRequired(raw json.RawMessage) error {
	var sender map[string]json.RawMessage
	if err := json.Unmarshal(raw, &sender); err != nil || sender == nil {
		return errors.New("invalid from field")
	}
	for _, key := range []string{"email", "name"} {
		if _, ok := sender[key]; !ok {
			return fmt.Errorf("missing from.%s field", key)
		}
	}
	return nil
}

func validateAttachmentsRequired(raw json.RawMessage) error {
	var attachments []json.RawMessage
	if err := json.Unmarshal(raw, &attachments); err != nil || attachments == nil {
		return errors.New("invalid attachments field")
	}
	for i, raw := range attachments {
		var attachment map[string]json.RawMessage
		if err := json.Unmarshal(raw, &attachment); err != nil || attachment == nil {
			return fmt.Errorf("invalid attachment %d", i)
		}
		for _, key := range []string{"name", "content_base64"} {
			if _, ok := attachment[key]; !ok {
				return fmt.Errorf("missing attachment %d field %s", i, key)
			}
		}
	}
	return nil
}

func (p PayloadV1) Validate() error {
	if p.SchemaVersion != 1 || !validUUID(p.JobID) || p.Channel != "email" || !validType(p.Type) {
		return errors.New("invalid payload")
	}
	if !validEmail(p.From.Email) || !validEmail(p.To) || (p.ReplyTo != nil && !validEmail(*p.ReplyTo)) {
		return errors.New("invalid email address")
	}
	if err := validateTextLengths(p); err != nil {
		return err
	}
	return validateAttachments(p.Attachments)
}

func validateTextLengths(p PayloadV1) error {
	for _, field := range []struct {
		name  string
		value string
		limit int
	}{{"subject", p.Subject, 200}, {"text_body", p.TextBody, 10000}, {"html_body", p.HTMLBody, 50000}, {"app_name", p.AppName, 100}} {
		length := utf8.RuneCountInString(field.value)
		if length > field.limit || (field.name == "app_name" && length == 0) {
			return fmt.Errorf("invalid %s length", field.name)
		}
	}
	return nil
}

func validateAttachments(attachments []Attachment) error {
	var total int
	for _, attachment := range attachments {
		nameLength := utf8.RuneCountInString(attachment.Name)
		if nameLength == 0 || nameLength > 255 {
			return errors.New("invalid attachment name")
		}
		decoded, err := base64.StdEncoding.Strict().DecodeString(attachment.ContentBase64)
		if err != nil {
			return errors.New("invalid attachment base64")
		}
		total += len(decoded)
		if total > maxDecodedAttachments {
			return errors.New("attachments exceed 10 MiB")
		}
	}
	return nil
}

func validEmail(value string) bool {
	parsed, err := mail.ParseAddress(value)
	return err == nil && parsed.Address == value && !strings.ContainsAny(value, "\r\n")
}

func validType(value string) bool {
	switch value {
	case "campaign", "info", "notification", "otp", "password_reset":
		return true
	default:
		return false
	}
}

func validUUID(value string) bool {
	if len(value) != 36 || value[8] != '-' || value[13] != '-' || value[18] != '-' || value[23] != '-' {
		return false
	}
	for i, char := range value {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			continue
		}
		if !isHex(char) {
			return false
		}
	}
	return true
}

func isHex(value rune) bool {
	return (value >= '0' && value <= '9') || (value >= 'a' && value <= 'f') || (value >= 'A' && value <= 'F')
}
