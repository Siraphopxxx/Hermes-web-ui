package email

import (
	"io"
	"mime/quotedprintable"
	"strings"
	"testing"

	"hermes-backend/internal/domain/service"
)

func TestBuildMessageEncodesThaiBodyAsQuotedPrintableUTF8(t *testing.T) {
	sender := &SMTPSender{cfg: SMTPConfig{FromAddress: "sender@example.com"}}
	body := "สวัสดี Hermes\nรายงานช่องโหว่ล่าสุด"

	data, err := sender.buildMessage(service.EmailMessage{
		To:       []string{"beam@example.com"},
		Subject:  "รายงานภาษาไทย",
		TextBody: body,
	})
	if err != nil {
		t.Fatalf("build message: %v", err)
	}

	raw := string(data)
	if !strings.Contains(raw, "Content-Type: text/plain; charset=UTF-8") {
		t.Fatalf("message missing UTF-8 content type:\n%s", raw)
	}
	if !strings.Contains(raw, "Content-Transfer-Encoding: quoted-printable") {
		t.Fatalf("message missing quoted-printable transfer encoding:\n%s", raw)
	}
	if strings.Contains(raw, body) {
		t.Fatalf("thai body was written as raw 8bit text instead of encoded body:\n%s", raw)
	}

	parts := strings.SplitN(raw, "\r\n\r\n", 2)
	if len(parts) != 2 {
		t.Fatalf("message missing header/body separator:\n%s", raw)
	}
	decoded, err := io.ReadAll(quotedprintable.NewReader(strings.NewReader(parts[1])))
	if err != nil {
		t.Fatalf("decode quoted-printable body: %v", err)
	}
	if got := string(decoded); got != normalizeNewlines(body) {
		t.Fatalf("decoded body = %q, want %q", got, normalizeNewlines(body))
	}
}
