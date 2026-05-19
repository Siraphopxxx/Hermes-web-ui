package middleware

import (
	"strings"

	"github.com/gofiber/fiber/v2"
)

// OptionalBearerAuth protects API routes when ADMIN_TOKEN is configured.
func OptionalBearerAuth(adminToken string) fiber.Handler {
	return func(c *fiber.Ctx) error {
		if strings.TrimSpace(adminToken) == "" {
			return c.Next()
		}

		token := strings.TrimSpace(c.Get("X-Hermes-Admin-Token"))
		if token == "" {
			authHeader := strings.TrimSpace(c.Get("Authorization"))
			if strings.HasPrefix(strings.ToLower(authHeader), "bearer ") {
				token = strings.TrimSpace(authHeader[7:])
			}
		}

		if token != adminToken {
			return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{
				"success": false,
				"error":   "unauthorized",
			})
		}
		return c.Next()
	}
}
