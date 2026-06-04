package usecase

import (
	"context"
	"errors"
	"strings"

	"hermes-backend/internal/domain/service"
)

type EmailUseCase struct {
	sender service.EmailSender
}

type SendEmailInput struct {
	To       []string `json:"to"`
	Cc       []string `json:"cc,omitempty"`
	Bcc      []string `json:"bcc,omitempty"`
	Subject  string   `json:"subject"`
	TextBody string   `json:"text,omitempty"`
	HTMLBody string   `json:"html,omitempty"`
	ReplyTo  string   `json:"reply_to,omitempty"`
}

type SendEmailResult struct {
	Recipients int    `json:"recipients"`
	Subject    string `json:"subject"`
	Status     string `json:"status"`
}

func NewEmailUseCase(sender service.EmailSender) *EmailUseCase {
	return &EmailUseCase{sender: sender}
}

func (uc *EmailUseCase) SendEmail(ctx context.Context, input SendEmailInput) (*SendEmailResult, error) {
	if uc == nil || uc.sender == nil {
		return nil, errors.New("email sender is not configured")
	}
	message := service.EmailMessage{
		To:       cleanStringSlice(input.To),
		Cc:       cleanStringSlice(input.Cc),
		Bcc:      cleanStringSlice(input.Bcc),
		Subject:  strings.TrimSpace(input.Subject),
		TextBody: strings.TrimSpace(input.TextBody),
		HTMLBody: strings.TrimSpace(input.HTMLBody),
		ReplyTo:  strings.TrimSpace(input.ReplyTo),
	}
	if len(message.To)+len(message.Cc)+len(message.Bcc) == 0 {
		return nil, errors.New("at least one recipient is required")
	}
	if message.Subject == "" {
		return nil, errors.New("subject is required")
	}
	if message.TextBody == "" && message.HTMLBody == "" {
		return nil, errors.New("email body is required")
	}
	if err := uc.sender.Send(ctx, message); err != nil {
		return nil, err
	}
	return &SendEmailResult{
		Recipients: len(message.To) + len(message.Cc) + len(message.Bcc),
		Subject:    message.Subject,
		Status:     "sent",
	}, nil
}

func cleanStringSlice(values []string) []string {
	cleaned := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			cleaned = append(cleaned, value)
		}
	}
	return cleaned
}
