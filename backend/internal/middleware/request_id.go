package middleware

import (
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/requestid"
)

// RequestID returns a middleware that injects a unique request ID.
func RequestID() fiber.Handler {
	return requestid.New()
}
