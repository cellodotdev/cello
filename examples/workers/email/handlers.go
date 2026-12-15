package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/cellodotdev/cello-sdk-go/worker"
)

type emailRequest struct { // the run input the API caller sends
	Template string `json:"template"`
	Email    string `json:"email"`
}

type template struct{ Subject, Body string }

type message struct { // output of fetch-template, input of send-email
	To      string `json:"to"`
	Subject string `json:"subject"`
	Body    string `json:"body"`
}

type sendResult struct {
	To   string `json:"to"`
	Sent bool   `json:"sent"`
}

// builtinTemplates stands in for a template store.
func builtinTemplates() map[string]template {
	return map[string]template{
		"welcome": {Subject: "Welcome to Cello", Body: "Thanks for signing up."},
		"receipt": {Subject: "Your receipt", Body: "Thanks for your order."},
	}
}

// fetchTemplate looks up the requested template and returns the message to send. The recipient is
// forwarded because a stage's input is the previous stage's output.
func fetchTemplate(templates map[string]template) func(context.Context, emailRequest) (message, error) {
	return func(_ context.Context, req emailRequest) (message, error) {
		if req.Template == "" || req.Email == "" {
			return message{}, worker.NonRetryable(errors.New("template and email are required"))
		}
		tpl, ok := templates[req.Template]
		if !ok {
			// A redelivery sees the same templates, so the run fails here and send-email is never queued.
			return message{}, worker.NonRetryable(fmt.Errorf("template %q not found", req.Template))
		}
		return message{To: req.Email, Subject: tpl.Subject, Body: tpl.Body}, nil
	}
}

// sendEmail logs the message instead of sending real mail.
func sendEmail(log *slog.Logger) func(context.Context, message) (sendResult, error) {
	return func(ctx context.Context, m message) (sendResult, error) {
		if m.To == "" {
			return sendResult{}, worker.NonRetryable(errors.New("message has no recipient"))
		}
		t, _ := worker.TaskFromContext(ctx)
		log.Info("email sent", "to", m.To, "subject", m.Subject, "task", t.ID)
		return sendResult{To: m.To, Sent: true}, nil
	}
}
