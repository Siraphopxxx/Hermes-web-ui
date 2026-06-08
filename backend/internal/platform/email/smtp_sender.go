package email

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"mime"
	"mime/quotedprintable"
	"net"
	"net/mail"
	"net/smtp"
	"strconv"
	"strings"
	"time"

	"hermes-backend/internal/domain/service"
)

type SMTPConfig struct {
	Host        string
	Port        int
	Username    string
	Password    string
	FromAddress string
	FromName    string
	UseTLS      bool
	StartTLS    bool
	Timeout     time.Duration
}

type SMTPSender struct {
	cfg SMTPConfig
}

func NewSMTPSender(cfg SMTPConfig) (*SMTPSender, error) {
	cfg.Host = strings.TrimSpace(cfg.Host)
	cfg.Username = strings.TrimSpace(cfg.Username)
	cfg.FromAddress = strings.TrimSpace(cfg.FromAddress)
	cfg.FromName = strings.TrimSpace(cfg.FromName)
	if cfg.Port == 0 {
		cfg.Port = 587
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 10 * time.Second
	}
	if cfg.Host == "" {
		return nil, errors.New("SMTP_HOST is required")
	}
	if cfg.FromAddress == "" {
		return nil, errors.New("SMTP_FROM is required")
	}
	if _, err := mail.ParseAddress(cfg.FromAddress); err != nil {
		return nil, fmt.Errorf("invalid SMTP_FROM: %w", err)
	}
	return &SMTPSender{cfg: cfg}, nil
}

func (s *SMTPSender) Send(ctx context.Context, message service.EmailMessage) error {
	if s == nil {
		return errors.New("email sender is not configured")
	}
	recipients, err := recipients(message)
	if err != nil {
		return err
	}
	data, err := s.buildMessage(message)
	if err != nil {
		return err
	}

	addr := net.JoinHostPort(s.cfg.Host, strconv.Itoa(s.cfg.Port))
	dialer := &net.Dialer{Timeout: s.cfg.Timeout}
	tlsConfig := &tls.Config{ServerName: s.cfg.Host, MinVersion: tls.VersionTLS12}

	var conn net.Conn
	if s.cfg.UseTLS {
		conn, err = tls.DialWithDialer(dialer, "tcp", addr, tlsConfig)
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return fmt.Errorf("connect smtp server: %w", err)
	}
	defer conn.Close()

	client, err := smtp.NewClient(conn, s.cfg.Host)
	if err != nil {
		return fmt.Errorf("create smtp client: %w", err)
	}
	defer client.Close()

	if !s.cfg.UseTLS && s.cfg.StartTLS {
		ok, _ := client.Extension("STARTTLS")
		if !ok {
			return errors.New("smtp server does not support STARTTLS; set SMTP_STARTTLS=false for local trusted SMTP only")
		}
		if err := client.StartTLS(tlsConfig); err != nil {
			return fmt.Errorf("starttls: %w", err)
		}
	}

	if s.cfg.Username != "" || s.cfg.Password != "" {
		auth := smtp.PlainAuth("", s.cfg.Username, s.cfg.Password, s.cfg.Host)
		if err := client.Auth(auth); err != nil {
			return fmt.Errorf("smtp auth: %w", err)
		}
	}
	if err := client.Mail(s.cfg.FromAddress); err != nil {
		return fmt.Errorf("smtp mail from: %w", err)
	}
	for _, recipient := range recipients {
		if err := client.Rcpt(recipient); err != nil {
			return fmt.Errorf("smtp rcpt %s: %w", recipient, err)
		}
	}
	writer, err := client.Data()
	if err != nil {
		return fmt.Errorf("smtp data: %w", err)
	}
	if _, err := writer.Write(data); err != nil {
		_ = writer.Close()
		return fmt.Errorf("write smtp data: %w", err)
	}
	if err := writer.Close(); err != nil {
		return fmt.Errorf("close smtp data: %w", err)
	}
	if err := client.Quit(); err != nil {
		return fmt.Errorf("smtp quit: %w", err)
	}
	return nil
}

func (s *SMTPSender) buildMessage(message service.EmailMessage) ([]byte, error) {
	subject := strings.TrimSpace(message.Subject)
	if subject == "" {
		return nil, errors.New("subject is required")
	}
	textBody := normalizeBody(message.TextBody)
	htmlBody := normalizeBody(message.HTMLBody)
	if textBody == "" && htmlBody == "" {
		return nil, errors.New("email body is required")
	}

	var buffer bytes.Buffer
	writer := bufio.NewWriter(&buffer)
	writeHeader(writer, "From", formatAddress(s.cfg.FromName, s.cfg.FromAddress))
	writeHeader(writer, "To", formatAddressList(message.To))
	if len(message.Cc) > 0 {
		writeHeader(writer, "Cc", formatAddressList(message.Cc))
	}
	if strings.TrimSpace(message.ReplyTo) != "" {
		writeHeader(writer, "Reply-To", sanitizeHeader(message.ReplyTo))
	}
	writeHeader(writer, "Subject", mime.QEncoding.Encode("utf-8", subject))
	writeHeader(writer, "Date", time.Now().Format(time.RFC1123Z))
	writeHeader(writer, "MIME-Version", "1.0")

	if textBody != "" && htmlBody != "" {
		boundary := fmt.Sprintf("hermes-%d", time.Now().UnixNano())
		writeHeader(writer, "Content-Type", fmt.Sprintf("multipart/alternative; boundary=%q", boundary))
		_, _ = writer.WriteString("\r\n")
		if err := writePart(writer, boundary, "text/plain; charset=UTF-8", textBody); err != nil {
			return nil, err
		}
		if err := writePart(writer, boundary, "text/html; charset=UTF-8", htmlBody); err != nil {
			return nil, err
		}
		_, _ = writer.WriteString("--" + boundary + "--\r\n")
	} else {
		contentType := "text/plain; charset=UTF-8"
		body := textBody
		if htmlBody != "" {
			contentType = "text/html; charset=UTF-8"
			body = htmlBody
		}
		writeHeader(writer, "Content-Type", contentType)
		writeHeader(writer, "Content-Transfer-Encoding", "quoted-printable")
		_, _ = writer.WriteString("\r\n")
		if err := writeQuotedPrintableBody(writer, body); err != nil {
			return nil, err
		}
	}
	if err := writer.Flush(); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

func recipients(message service.EmailMessage) ([]string, error) {
	all := append([]string{}, message.To...)
	all = append(all, message.Cc...)
	all = append(all, message.Bcc...)
	if len(all) == 0 {
		return nil, errors.New("at least one recipient is required")
	}
	normalized := make([]string, 0, len(all))
	for _, item := range all {
		address := strings.TrimSpace(item)
		if address == "" {
			continue
		}
		parsed, err := mail.ParseAddress(address)
		if err != nil {
			return nil, fmt.Errorf("invalid recipient %q: %w", address, err)
		}
		normalized = append(normalized, parsed.Address)
	}
	if len(normalized) == 0 {
		return nil, errors.New("at least one recipient is required")
	}
	return normalized, nil
}

func writeHeader(writer *bufio.Writer, key string, value string) {
	_, _ = writer.WriteString(key + ": " + value + "\r\n")
}

func writePart(writer *bufio.Writer, boundary string, contentType string, body string) error {
	_, _ = writer.WriteString("--" + boundary + "\r\n")
	writeHeader(writer, "Content-Type", contentType)
	writeHeader(writer, "Content-Transfer-Encoding", "quoted-printable")
	_, _ = writer.WriteString("\r\n")
	if err := writeQuotedPrintableBody(writer, body); err != nil {
		return err
	}
	_, _ = writer.WriteString("\r\n")
	return nil
}

func writeQuotedPrintableBody(writer *bufio.Writer, body string) error {
	qp := quotedprintable.NewWriter(writer)
	if _, err := qp.Write([]byte(normalizeNewlines(body))); err != nil {
		_ = qp.Close()
		return err
	}
	return qp.Close()
}

func formatAddress(name string, address string) string {
	addr := mail.Address{Name: strings.TrimSpace(name), Address: strings.TrimSpace(address)}
	return addr.String()
}

func formatAddressList(values []string) string {
	addresses := make([]string, 0, len(values))
	for _, value := range values {
		parsed, err := mail.ParseAddress(strings.TrimSpace(value))
		if err == nil {
			addresses = append(addresses, parsed.String())
		}
	}
	return strings.Join(addresses, ", ")
}

func sanitizeHeader(value string) string {
	replacer := strings.NewReplacer("\r", "", "\n", "")
	return replacer.Replace(strings.TrimSpace(value))
}

func normalizeBody(value string) string {
	return strings.TrimSpace(strings.ReplaceAll(value, "\u0000", ""))
}

func normalizeNewlines(value string) string {
	value = strings.ReplaceAll(value, "\r\n", "\n")
	value = strings.ReplaceAll(value, "\r", "\n")
	return strings.ReplaceAll(value, "\n", "\r\n")
}
