package usecase

import (
	"context"
	"testing"

	"hermes-backend/internal/domain/service"
)

type fakeEmailSender struct {
	message service.EmailMessage
	calls   int
	err     error
}

func (f *fakeEmailSender) Send(_ context.Context, message service.EmailMessage) error {
	f.calls++
	f.message = message
	return f.err
}

func TestEmailUseCaseSendsMessage(t *testing.T) {
	sender := &fakeEmailSender{}
	uc := NewEmailUseCase(sender)

	result, err := uc.SendEmail(context.Background(), SendEmailInput{
		To:       []string{" beam@example.com "},
		Cc:       []string{"team@example.com"},
		Subject:  " Daily summary ",
		TextBody: "Hello from Hermes",
	})
	if err != nil {
		t.Fatalf("SendEmail returned error: %v", err)
	}
	if sender.calls != 1 {
		t.Fatalf("expected sender to be called once, got %d", sender.calls)
	}
	if sender.message.To[0] != "beam@example.com" {
		t.Fatalf("expected trimmed recipient, got %q", sender.message.To[0])
	}
	if sender.message.Subject != "Daily summary" {
		t.Fatalf("expected trimmed subject, got %q", sender.message.Subject)
	}
	if result.Recipients != 2 || result.Status != "sent" {
		t.Fatalf("unexpected result: %+v", result)
	}
}

func TestEmailUseCaseRequiresConfiguredSender(t *testing.T) {
	uc := NewEmailUseCase(nil)
	_, err := uc.SendEmail(context.Background(), SendEmailInput{
		To:       []string{"beam@example.com"},
		Subject:  "Hello",
		TextBody: "Body",
	})
	if err == nil {
		t.Fatal("expected missing sender error")
	}
}

func TestEmailUseCaseValidatesRequiredFields(t *testing.T) {
	tests := []struct {
		name  string
		input SendEmailInput
	}{
		{
			name: "recipient",
			input: SendEmailInput{
				Subject:  "Hello",
				TextBody: "Body",
			},
		},
		{
			name: "subject",
			input: SendEmailInput{
				To:       []string{"beam@example.com"},
				TextBody: "Body",
			},
		},
		{
			name: "body",
			input: SendEmailInput{
				To:      []string{"beam@example.com"},
				Subject: "Hello",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			uc := NewEmailUseCase(&fakeEmailSender{})
			if _, err := uc.SendEmail(context.Background(), tt.input); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}
