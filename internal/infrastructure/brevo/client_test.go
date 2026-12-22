package brevo

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestSendRequestShape(t *testing.T) {
	var got map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v3/smtp/email" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("api-key") != "test-key" {
			t.Errorf("api-key = %q", r.Header.Get("api-key"))
		}
		if r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("content type = %q", r.Header.Get("Content-Type"))
		}
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode request: %v", err)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	client := NewClientWithBaseURL(server.URL, "test-key", time.Second)
	_, err := client.Send(context.Background(), Email{
		FromEmail: "sender@example.com", FromName: "Sender", To: "to@example.com",
		Subject: "subject", Text: "text", HTML: "<p>html</p>",
		Attachments: []Attachment{{Name: "doc.txt", ContentBase64: "aGVsbG8="}},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"sender":      map[string]any{"email": "sender@example.com", "name": "Sender"},
		"to":          []any{map[string]any{"email": "to@example.com"}},
		"subject":     "subject",
		"textContent": "text",
		"htmlContent": "<p>html</p>",
		"attachment":  []any{map[string]any{"name": "doc.txt", "content": "aGVsbG8="}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("request JSON = %#v, want %#v", got, want)
	}
	if _, ok := got["replyTo"]; ok {
		t.Fatal("replyTo was sent when empty")
	}
}

func TestSendReturnsMessageID(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"messageId":"<abc@smtp-relay>"}`))
	}))
	defer server.Close()

	id, err := NewClientWithBaseURL(server.URL, "key", time.Second).Send(context.Background(), Email{})
	if err != nil || id != "<abc@smtp-relay>" {
		t.Fatalf("Send = (%q, %v), want message ID", id, err)
	}
}

func TestSendErrorKeepsOnlyMessage(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"message":"invalid recipient","recipient":"person@example.com","raw":"person@example.com"}`))
	}))
	defer server.Close()

	_, err := NewClientWithBaseURL(server.URL, "key", time.Second).Send(context.Background(), Email{})
	var providerErr *Error
	if !errors.As(err, &providerErr) || providerErr.Status != http.StatusBadRequest || providerErr.Message != "invalid recipient" {
		t.Fatalf("Send error = %#v, want parsed Brevo message only", err)
	}
	if strings.Contains(providerErr.Error(), "person@example.com") {
		t.Fatal("provider error exposed response fields outside message")
	}
}

func TestSendTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(100 * time.Millisecond)
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()

	_, err := NewClientWithBaseURL(server.URL, "key", 20*time.Millisecond).Send(context.Background(), Email{})
	var providerErr *Error
	if !errors.As(err, &providerErr) || !providerErr.Timeout {
		t.Fatalf("Send error = %#v, want timeout", err)
	}
}
