package handler

import (
	"strings"

	"github.com/gofiber/fiber/v2"

	"hermes-backend/internal/usecase"
	"hermes-backend/pkg/response"
)

type EmailHandler struct {
	emailUseCase *usecase.EmailUseCase
}

func NewEmailHandler(emailUseCase *usecase.EmailUseCase) *EmailHandler {
	return &EmailHandler{emailUseCase: emailUseCase}
}

type sendEmailRequest struct {
	To      []string `json:"to"`
	Cc      []string `json:"cc,omitempty"`
	Bcc     []string `json:"bcc,omitempty"`
	Subject string   `json:"subject"`
	Body    string   `json:"body,omitempty"`
	Text    string   `json:"text,omitempty"`
	HTML    string   `json:"html,omitempty"`
	IsHTML  bool     `json:"is_html,omitempty"`
	ReplyTo string   `json:"reply_to,omitempty"`
}

func (h *EmailHandler) SendEmail(c *fiber.Ctx) error {
	if h.emailUseCase == nil {
		return response.Error(c, fiber.StatusServiceUnavailable, "email sender is not configured")
	}
	var req sendEmailRequest
	if err := c.BodyParser(&req); err != nil {
		return response.Error(c, fiber.StatusBadRequest, "Invalid email JSON body")
	}
	textBody := req.Text
	htmlBody := req.HTML
	if strings.TrimSpace(req.Body) != "" {
		if req.IsHTML {
			htmlBody = req.Body
		} else {
			textBody = req.Body
		}
	}
	result, err := h.emailUseCase.SendEmail(c.UserContext(), usecase.SendEmailInput{
		To:       req.To,
		Cc:       req.Cc,
		Bcc:      req.Bcc,
		Subject:  req.Subject,
		TextBody: textBody,
		HTMLBody: htmlBody,
		ReplyTo:  req.ReplyTo,
	})
	if err != nil {
		return response.Error(c, fiber.StatusBadRequest, err.Error())
	}
	return response.Success(c, result)
}
