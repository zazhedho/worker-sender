package message

import (
	"reflect"
	"testing"
	"time"
)

func TestDelaySchedule(t *testing.T) {
	policy := Policy{Delays: []time.Duration{10 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute, 15 * time.Minute, 30 * time.Minute, time.Hour}}
	want := []time.Duration{10 * time.Second, 10 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute, 15 * time.Minute, 30 * time.Minute, time.Hour}
	for attempts, delay := range want {
		if got := policy.Delay(attempts); got != delay {
			t.Errorf("Delay(%d) = %s, want %s", attempts, got, delay)
		}
	}
	for _, attempts := range []int{9, 20} {
		if got := policy.Delay(attempts); got != time.Hour {
			t.Errorf("Delay(%d) = %s, want 1h", attempts, got)
		}
	}
}

func TestWindows(t *testing.T) {
	policy := Policy{Windows: map[string]time.Duration{
		"otp": 10 * time.Minute, "password_reset": 10 * time.Minute,
		"campaign": 6 * time.Hour, "info": 6 * time.Hour, "notification": 6 * time.Hour,
	}}
	for typ, want := range policy.Windows {
		if got, ok := policy.Window(typ); !ok || got != want {
			t.Errorf("Window(%q) = %s, %t; want %s, true", typ, got, ok, want)
		}
	}
	if _, ok := policy.Window("unknown"); ok {
		t.Fatal("Window(unknown) is present")
	}
}

func TestDelayLabel(t *testing.T) {
	for delay, want := range map[time.Duration]string{
		10 * time.Second: "10s", 30 * time.Second: "30s", time.Minute: "1m", 2 * time.Minute: "2m",
		5 * time.Minute: "5m", 15 * time.Minute: "15m", 30 * time.Minute: "30m", time.Hour: "1h",
		2 * time.Hour: "2h", 90 * time.Minute: "90m", 1500 * time.Millisecond: "1.5s",
	} {
		if got := DelayLabel(delay); got != want {
			t.Errorf("DelayLabel(%s) = %q, want %q", delay, got, want)
		}
	}
}

func TestParseEnvelopeRejectsMissingJobID(t *testing.T) {
	_, err := ParseEnvelope([]byte(`{"schema_version":1,"channel":"email","type":"otp","created_at":"2026-12-18T10:00:00Z"}`))
	if err == nil {
		t.Fatal("ParseEnvelope accepted a missing job_id")
	}
}

func TestStatusesAndTerminal(t *testing.T) {
	if !reflect.DeepEqual([]Status{Queued, Published, Processing, Retrying, Sent, Failed}, []Status{"queued", "published", "processing", "retrying", "sent", "failed"}) {
		t.Fatal("status values changed")
	}
	for _, status := range []Status{Sent, Failed} {
		if !status.Terminal() {
			t.Errorf("%q is not terminal", status)
		}
	}
	for _, status := range []Status{Queued, Published, Processing, Retrying} {
		if status.Terminal() {
			t.Errorf("%q is terminal", status)
		}
	}
}
