package server

import (
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/gofiber/fiber/v2"
)

// New creates a new Fiber application with default configuration.
func New() *fiber.App {
	app := fiber.New(fiber.Config{
		AppName:      "Hermes Web UI API",
		ServerHeader: "Fiber",
		BodyLimit:    10 * 1024 * 1024, // 10MB
	})

	return app
}

// Start begins listening on the specified port and handles graceful shutdown.
func Start(app *fiber.App, port string) {
	// Graceful shutdown channel
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)

	go func() {
		if err := app.Listen(fmt.Sprintf(":%s", port)); err != nil {
			slog.Error("Failed to start server", "error", err)
			os.Exit(1)
		}
	}()

	slog.Info("Server started", "port", port)

	<-quit
	slog.Info("Shutting down server...")

	if err := app.Shutdown(); err != nil {
		slog.Error("Server forced to shutdown", "error", err)
	}

	slog.Info("Server exited gracefully")
}
