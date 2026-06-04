// @title           Hermes Web UI API
// @version         1.0
// @description     Backend API for the Hermes Agent Web UI. Provides chat endpoints that communicate with the Hermes AI Agent via the OpenAI-compatible Responses API.
// @host            localhost:3000
// @BasePath        /
// @schemes         http
package main

import (
	"context"
	"log/slog"
	"time"

	fiberSwagger "github.com/swaggo/fiber-swagger"

	"hermes-backend/internal/adapter/handler"
	"hermes-backend/internal/adapter/repository"
	"hermes-backend/internal/adapter/storage"
	"hermes-backend/internal/middleware"
	"hermes-backend/internal/platform/config"
	"hermes-backend/internal/platform/database"
	"hermes-backend/internal/platform/email"
	"hermes-backend/internal/platform/logger"
	"hermes-backend/internal/platform/server"
	"hermes-backend/internal/usecase"

	_ "hermes-backend/docs" // Swagger generated docs
)

func main() {
	// 1. Setup logger
	logger.Setup()
	slog.Info("Starting Hermes Web UI API...")

	// 2. Load configuration
	cfg := config.Load()

	// 3. Initialize database
	db, err := database.ConnectDB()
	if err != nil {
		slog.Error("Failed to connect to database", "error", err)
		panic("Database connection failed")
	}

	// 4. Initialize repositories (adapters)
	hermesRepo := repository.NewHermesRepository(cfg.HermesAPIURL, cfg.HermesAPIKey, cfg.HermesModel)
	convRepo := repository.NewSQLiteConversationRepository(db)
	agentRepo := repository.NewSQLiteAgentRepository(db)
	taskRepo := repository.NewSQLiteTaskRepository(db)
	orchestrationRepo := repository.NewSQLiteOrchestrationRepository(db)
	artifactRepo := repository.NewSQLiteArtifactRepository(db)
	scheduledJobRepo := repository.NewSQLiteScheduledJobRepository(db)
	artifactStorage, err := storage.NewFileArtifactStorage(cfg.ArtifactStorageDir)
	if err != nil {
		slog.Error("Failed to initialize artifact storage", "error", err)
		panic("Artifact storage initialization failed")
	}

	// 5. Initialize use cases
	chatUseCase := usecase.NewChatUseCase(hermesRepo, convRepo, agentRepo, taskRepo, orchestrationRepo)
	artifactUseCase := usecase.NewArtifactUseCase(artifactRepo, artifactStorage, cfg.PublicBaseURL)
	chatUseCase.SetArtifactUseCase(artifactUseCase)
	chatUseCase.StartOrchestrationWorkers(cfg.OrchestrationWorkers)
	if err := chatUseCase.RecoverQueuedOrchestrationJobs(); err != nil {
		slog.Error("Failed to recover orchestration jobs", "error", err)
	}
	healthUseCase := usecase.NewHealthUseCase(cfg.HermesAPIURL)
	convUseCase := usecase.NewConversationUseCase(convRepo)
	agentUseCase := usecase.NewAgentUseCase(agentRepo)
	var emailUseCase *usecase.EmailUseCase
	if cfg.SMTPHost != "" || cfg.SMTPFrom != "" {
		emailSender, err := email.NewSMTPSender(email.SMTPConfig{
			Host:        cfg.SMTPHost,
			Port:        cfg.SMTPPort,
			Username:    cfg.SMTPUsername,
			Password:    cfg.SMTPPassword,
			FromAddress: cfg.SMTPFrom,
			FromName:    cfg.SMTPFromName,
			UseTLS:      cfg.SMTPUseTLS,
			StartTLS:    cfg.SMTPStartTLS,
			Timeout:     time.Duration(cfg.SMTPTimeoutMS) * time.Millisecond,
		})
		if err != nil {
			slog.Warn("Email delivery disabled", "error", err)
		} else {
			emailUseCase = usecase.NewEmailUseCase(emailSender)
		}
	}
	scheduledJobUseCase := usecase.NewScheduledJobUseCase(
		scheduledJobRepo,
		chatUseCase,
		emailUseCase,
		usecase.ScheduledJobConfig{
			DefaultTimezone: cfg.SchedulerTimezone,
			PollInterval:    time.Duration(cfg.SchedulerTickSeconds) * time.Second,
			DefaultMode:     "auto",
		},
	)
	scheduledJobUseCase.Start(context.Background())

	// 6. Initialize handlers
	chatHandler := handler.NewChatHandler(chatUseCase)
	artifactHandler := handler.NewArtifactHandler(artifactUseCase)
	healthHandler := handler.NewHealthHandler(healthUseCase)
	convHandler := handler.NewConversationHandler(convUseCase)
	agentHandler := handler.NewAgentHandler(agentUseCase)
	emailHandler := handler.NewEmailHandler(emailUseCase)
	scheduledJobHandler := handler.NewScheduledJobHandler(scheduledJobUseCase)

	// 6. Create Fiber app
	app := server.New()

	// 7. Register middlewares
	app.Use(middleware.Recovery())
	app.Use(middleware.RequestID())
	app.Use(middleware.Logger())
	app.Use(middleware.SetupCORS(cfg.CORSAllowOrigins))

	// 8. Register routes
	api := app.Group("/api")

	// Health routes
	api.Get("/health", healthHandler.Check)
	api.Get("/health/hermes", healthHandler.CheckHermes)

	api.Use(middleware.OptionalBearerAuth(cfg.AdminToken))

	// Metrics routes
	api.Get("/metrics", chatHandler.GetMetrics)

	// Email routes
	api.Post("/email/send", emailHandler.SendEmail)
	api.Post("/email/test", emailHandler.SendEmail)

	// Scheduled job routes
	api.Post("/scheduled-jobs", scheduledJobHandler.Create)
	api.Get("/scheduled-jobs", scheduledJobHandler.List)
	api.Get("/scheduled-jobs/:id", scheduledJobHandler.Get)
	api.Patch("/scheduled-jobs/:id", scheduledJobHandler.Update)
	api.Delete("/scheduled-jobs/:id", scheduledJobHandler.Delete)
	api.Post("/scheduled-jobs/:id/run", scheduledJobHandler.RunNow)
	api.Get("/scheduled-jobs/:id/runs", scheduledJobHandler.ListRuns)

	// Chat routes
	api.Post("/chat", chatHandler.SendMessage)
	api.Post("/chat/stream", chatHandler.StreamMessage)
	api.Post("/chat/jobs", chatHandler.EnqueueMessage)
	api.Get("/chat/jobs", chatHandler.GetJobs)
	api.Get("/chat/jobs/:id", chatHandler.GetJob)
	api.Post("/chat/jobs/:id/retry", chatHandler.RetryJob)
	api.Post("/chat/jobs/:id/cancel", chatHandler.CancelJob)
	api.Post("/chat/jobs/:id/pause", chatHandler.PauseJob)
	api.Post("/chat/jobs/:id/resume", chatHandler.ResumeJob)

	// Artifact routes
	api.Post("/artifacts", artifactHandler.UploadArtifact)
	api.Get("/artifacts/:id/download", artifactHandler.DownloadArtifact)
	api.Get("/artifacts/:id", artifactHandler.GetArtifact)

	// Conversation routes
	api.Get("/conversations", convHandler.GetConversations)
	api.Get("/conversations/:id/replay", chatHandler.GetReplay)
	api.Get("/conversations/:id/artifacts", artifactHandler.GetConversationArtifacts)
	api.Get("/conversations/:id", convHandler.GetConversation)
	api.Patch("/conversations/:id", convHandler.UpdateConversationTitle)
	api.Delete("/conversations/:id", convHandler.DeleteConversation)

	// Agent routes
	api.Post("/agents", agentHandler.CreateAgent)
	api.Get("/agents", agentHandler.GetAgents)
	api.Get("/agents/:id", agentHandler.GetAgent)
	api.Put("/agents/:id", agentHandler.UpdateAgent)
	api.Delete("/agents/:id", agentHandler.DeleteAgent)
	api.Post("/agents/:id/health", agentHandler.CheckHealth)

	// Swagger docs
	app.Get("/swagger/*", fiberSwagger.WrapHandler)

	// 9. Start server
	server.Start(app, cfg.Port)
}
