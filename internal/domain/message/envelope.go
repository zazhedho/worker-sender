package message

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

type Envelope struct {
	SchemaVersion int       `json:"schema_version"`
	JobID         string    `json:"job_id"`
	Channel       string    `json:"channel"`
	Type          string    `json:"type"`
	CreatedAt     time.Time `json:"created_at"`
}

func ParseEnvelope(raw []byte) (Envelope, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return Envelope{}, errors.New("invalid message envelope")
	}
	for _, key := range []string{"schema_version", "job_id", "channel", "type", "created_at"} {
		if _, ok := fields[key]; !ok {
			return Envelope{}, fmt.Errorf("message envelope is missing %s", key)
		}
	}
	var envelope Envelope
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return Envelope{}, errors.New("invalid message envelope")
	}
	if envelope.SchemaVersion < 1 || !validUUID(envelope.JobID) || strings.TrimSpace(envelope.Channel) == "" ||
		strings.TrimSpace(envelope.Type) == "" {
		return Envelope{}, errors.New("invalid message envelope")
	}
	return envelope, nil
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
