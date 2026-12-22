package brevo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

const defaultBaseURL = "https://api.brevo.com"

type Email struct {
	FromEmail, FromName, To, ReplyTo, Subject, Text, HTML string
	Attachments                                           []Attachment
}

type Attachment struct {
	Name, ContentBase64 string
}

type Error struct {
	Status  int
	Message string
	Timeout bool
}

func (e *Error) Error() string {
	if e.Status != 0 {
		return fmt.Sprintf("Brevo request failed (HTTP %d): %s", e.Status, e.Message)
	}
	if e.Timeout {
		return "Brevo request timed out"
	}
	return "Brevo request failed"
}

type Client struct {
	apiKey string
	url    string
	http   *http.Client
}

func NewClient(apiKey string, timeout time.Duration) *Client {
	return NewClientWithBaseURL(defaultBaseURL, apiKey, timeout)
}

func NewClientWithBaseURL(baseURL, apiKey string, timeout time.Duration) *Client {
	if baseURL == "" {
		baseURL = defaultBaseURL
	}
	return &Client{apiKey: apiKey, url: strings.TrimRight(baseURL, "/") + "/v3/smtp/email", http: &http.Client{Timeout: timeout}}
}

func (c *Client) Send(ctx context.Context, email Email) (string, error) {
	requestBody := emailRequest{
		Sender: sender{Email: email.FromEmail, Name: email.FromName},
		To:     []recipient{{Email: email.To}}, Subject: email.Subject,
		Text: email.Text, HTML: email.HTML,
	}
	if email.ReplyTo != "" {
		requestBody.ReplyTo = &recipient{Email: email.ReplyTo}
	}
	for _, attachment := range email.Attachments {
		requestBody.Attachments = append(requestBody.Attachments, requestAttachment{Name: attachment.Name, Content: attachment.ContentBase64})
	}
	encoded, err := json.Marshal(requestBody)
	if err != nil {
		return "", &Error{Message: "invalid email request"}
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, strings.NewReader(string(encoded)))
	if err != nil {
		return "", &Error{Message: "invalid email request"}
	}
	request.Header.Set("api-key", c.apiKey)
	request.Header.Set("Content-Type", "application/json")
	response, err := c.http.Do(request)
	if err != nil {
		var networkError net.Error
		timeout := errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &networkError) && networkError.Timeout())
		return "", &Error{Message: "request failed", Timeout: timeout}
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		var providerError struct {
			Message string `json:"message"`
		}
		message := http.StatusText(response.StatusCode)
		if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&providerError); err == nil && providerError.Message != "" {
			message = providerError.Message
		}
		return "", &Error{Status: response.StatusCode, Message: message}
	}
	var result struct {
		MessageID string `json:"messageId"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&result); err != nil && !errors.Is(err, io.EOF) {
		return "", &Error{Status: response.StatusCode, Message: "invalid provider response"}
	}
	return result.MessageID, nil
}

type emailRequest struct {
	Sender      sender              `json:"sender"`
	To          []recipient         `json:"to"`
	ReplyTo     *recipient          `json:"replyTo,omitempty"`
	Subject     string              `json:"subject"`
	Text        string              `json:"textContent,omitempty"`
	HTML        string              `json:"htmlContent,omitempty"`
	Attachments []requestAttachment `json:"attachment,omitempty"`
}

type sender struct {
	Email string `json:"email"`
	Name  string `json:"name"`
}

type recipient struct {
	Email string `json:"email"`
}

type requestAttachment struct {
	Name    string `json:"name"`
	Content string `json:"content"`
}
