package email

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
)

func TestDecodePayloadV1ContractExample(t *testing.T) {
	doc, err := os.ReadFile("../../../docs/contracts/message.email.v1.md")
	if err != nil {
		t.Fatal(err)
	}
	const open = "```json\n"
	start := strings.Index(string(doc), open)
	if start < 0 {
		t.Fatal("contract has no JSON example")
	}
	start += len(open)
	end := strings.Index(string(doc[start:]), "\n```")
	if end < 0 {
		t.Fatal("contract JSON example is not closed")
	}
	raw := strings.ReplaceAll(string(doc[start:start+end]), "JVBERi0xLjQK...", "JVBERi0xLjQK")
	if _, err := DecodePayloadV1([]byte(raw)); err != nil {
		t.Fatalf("DecodePayloadV1(contract example) = %v", err)
	}
}

func TestDecodePayloadV1Rejects(t *testing.T) {
	base := map[string]any{
		"schema_version": 1, "job_id": "0193f6c2-0000-7000-8000-000000000001", "channel": "email", "type": "otp",
		"from": map[string]any{"email": "no-reply@example.com", "name": "Example"}, "to": "person@example.com",
		"reply_to": nil, "subject": "verify", "text_body": "", "html_body": "", "attachments": []any{},
		"app_name": "Example", "created_at": "2026-12-18T10:00:00Z",
	}
	for _, test := range []struct {
		name   string
		change func(map[string]any)
	}{
		{"wrong schema version", func(p map[string]any) { p["schema_version"] = 2 }},
		{"wrong channel", func(p map[string]any) { p["channel"] = "sms" }},
		{"subject too long", func(p map[string]any) { p["subject"] = strings.Repeat("a", 201) }},
		{"bad base64", func(p map[string]any) {
			p["attachments"] = []any{map[string]any{"name": "file.txt", "content_base64": "%%%"}}
		}},
		{"unknown type", func(p map[string]any) { p["type"] = "unknown" }},
		{"unknown property", func(p map[string]any) { p["other"] = "value" }},
		{"missing required field", func(p map[string]any) { delete(p, "text_body") }},
	} {
		t.Run(test.name, func(t *testing.T) {
			payload := clonePayloadMap(t, base)
			test.change(payload)
			raw, err := json.Marshal(payload)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := DecodePayloadV1(raw); err == nil {
				t.Fatal("DecodePayloadV1 accepted invalid payload")
			}
		})
	}
}

func TestDecodePayloadV1RejectsOversizedAttachments(t *testing.T) {
	payload := map[string]any{
		"schema_version": 1, "job_id": "0193f6c2-0000-7000-8000-000000000001", "channel": "email", "type": "otp",
		"from": map[string]any{"email": "no-reply@example.com", "name": "Example"}, "to": "person@example.com",
		"reply_to": nil, "subject": "verify", "text_body": "", "html_body": "",
		"attachments": []any{map[string]any{"name": "file.bin", "content_base64": base64.StdEncoding.EncodeToString(make([]byte, maxDecodedAttachments+1))}},
		"app_name":    "Example", "created_at": "2026-12-18T10:00:00Z",
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodePayloadV1(raw); err == nil {
		t.Fatal("DecodePayloadV1 accepted attachments over 10 MiB")
	}
}

func TestSchemaRequiredMatchesStruct(t *testing.T) {
	raw, err := os.ReadFile("../../../docs/contracts/message.email.v1.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	var schema struct {
		Required []string `json:"required"`
	}
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatal(err)
	}
	typ := reflect.TypeOf(PayloadV1{})
	tags := make(map[string]bool, typ.NumField())
	for i := range typ.NumField() {
		tags[strings.Split(typ.Field(i).Tag.Get("json"), ",")[0]] = true
	}
	for _, key := range schema.Required {
		if !tags[key] {
			t.Errorf("required schema key %q has no PayloadV1 JSON tag", key)
		}
	}
}

func clonePayloadMap(t *testing.T, source map[string]any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(source)
	if err != nil {
		t.Fatal(err)
	}
	var clone map[string]any
	if err := json.Unmarshal(raw, &clone); err != nil {
		t.Fatal(err)
	}
	return clone
}
