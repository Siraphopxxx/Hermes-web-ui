package service

import "context"

type EmailMessage struct {
	To       []string
	Cc       []string
	Bcc      []string
	Subject  string
	TextBody string
	HTMLBody string
	ReplyTo  string
}

type EmailSender interface {
	Send(ctx context.Context, message EmailMessage) error
}
