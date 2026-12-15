package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

func TestFetchTemplate(t *testing.T) {
	out, err := fetchTemplate(builtinTemplates())(t.Context(), emailRequest{Template: "welcome", Email: "ada@example.com"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"to":"ada@example.com","subject":"Welcome to Cello","body":"Thanks for signing up."}`
	if string(got) != want {
		t.Fatalf("output = %s\nwant     %s", got, want)
	}
}

func TestFetchTemplateFailures(t *testing.T) {
	tests := []struct {
		name  string
		input emailRequest
		want  string
	}{
		{"unknown template", emailRequest{Template: "nope", Email: "ada@example.com"}, `template "nope" not found`},
		{"missing email", emailRequest{Template: "welcome"}, "template and email are required"},
		{"missing template", emailRequest{Email: "ada@example.com"}, "template and email are required"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := fetchTemplate(builtinTemplates())(t.Context(), tt.input)
			if err == nil || err.Error() != tt.want {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestSendEmail(t *testing.T) {
	var logs bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	input := message{To: "ada@example.com", Subject: "Welcome to Cello", Body: "Thanks for signing up."}

	out, err := sendEmail(log)(t.Context(), input)
	if err != nil {
		t.Fatal(err)
	}
	got, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"to":"ada@example.com","sent":true}`; string(got) != want {
		t.Fatalf("output = %s\nwant     %s", got, want)
	}
	if !strings.Contains(logs.String(), `"to":"ada@example.com"`) {
		t.Fatalf("log = %s", logs.String())
	}
}
