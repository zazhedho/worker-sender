package email

import (
	"time"

	"worker-sender/internal/domain/message"
)

func Policy() message.Policy {
	return message.Policy{
		Windows: map[string]time.Duration{
			"otp": 10 * time.Minute, "password_reset": 10 * time.Minute,
			"campaign": 6 * time.Hour, "info": 6 * time.Hour, "notification": 6 * time.Hour,
		},
		Delays: []time.Duration{
			10 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute,
			5 * time.Minute, 15 * time.Minute, 30 * time.Minute, time.Hour,
		},
	}
}
