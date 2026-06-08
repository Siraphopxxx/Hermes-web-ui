package config

import (
	"log"
	"os"
	"strconv"

	"github.com/joho/godotenv"
)

// Config holds the application configuration.
type Config struct {
	// Server
	Port string

	// Hermes Agent
	HermesAPIURL string
	HermesAPIKey string
	HermesModel  string

	// CORS
	CORSAllowOrigins string

	// Security and workers
	AdminToken           string
	OrchestrationWorkers int

	// Artifact storage
	ArtifactStorageDir string
	PublicBaseURL      string

	// Email delivery
	SMTPHost      string
	SMTPPort      int
	SMTPUsername  string
	SMTPPassword  string
	SMTPFrom      string
	SMTPFromName  string
	SMTPUseTLS    bool
	SMTPStartTLS  bool
	SMTPTimeoutMS int

	// Scheduled jobs
	SchedulerTimezone    string
	SchedulerTickSeconds int
}

// Load reads configuration from .env file and environment variables.
func Load() *Config {
	// Load .env file (ignore error if not found — production uses real env vars)
	if err := godotenv.Load(); err != nil {
		log.Println("[Config] No .env file found, using environment variables")
	}

	return &Config{
		Port:                 getEnv("PORT", "3000"),
		HermesAPIURL:         getEnv("HERMES_API_URL", "http://127.0.0.1:8642"),
		HermesAPIKey:         getEnv("HERMES_API_KEY", ""),
		HermesModel:          getEnv("HERMES_MODEL", "hermes-agent"),
		CORSAllowOrigins:     getEnv("CORS_ALLOW_ORIGINS", "http://localhost:4200"),
		AdminToken:           getEnv("ADMIN_TOKEN", ""),
		OrchestrationWorkers: getEnvInt("ORCHESTRATION_WORKERS", 2),
		ArtifactStorageDir:   getEnv("ARTIFACT_STORAGE_DIR", ".artifacts"),
		PublicBaseURL:        getEnv("PUBLIC_BASE_URL", "http://localhost:3000"),
		SMTPHost:             getEnv("SMTP_HOST", ""),
		SMTPPort:             getEnvInt("SMTP_PORT", 587),
		SMTPUsername:         getEnv("SMTP_USERNAME", ""),
		SMTPPassword:         getEnv("SMTP_PASSWORD", ""),
		SMTPFrom:             getEnv("SMTP_FROM", ""),
		SMTPFromName:         getEnv("SMTP_FROM_NAME", "Hermes"),
		SMTPUseTLS:           getEnvBool("SMTP_USE_TLS", false),
		SMTPStartTLS:         getEnvBool("SMTP_STARTTLS", true),
		SMTPTimeoutMS:        getEnvInt("SMTP_TIMEOUT_MS", 10000),
		SchedulerTimezone:    getEnv("SCHEDULER_TIMEZONE", "Asia/Bangkok"),
		SchedulerTickSeconds: getEnvInt("SCHEDULER_TICK_SECONDS", 30),
	}
}

// getEnv returns the value of an environment variable or a default value.
func getEnv(key, defaultValue string) string {
	if value, exists := os.LookupEnv(key); exists {
		return value
	}
	return defaultValue
}

func getEnvInt(key string, defaultValue int) int {
	value, exists := os.LookupEnv(key)
	if !exists || value == "" {
		return defaultValue
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return defaultValue
	}
	return parsed
}

func getEnvBool(key string, defaultValue bool) bool {
	value, exists := os.LookupEnv(key)
	if !exists || value == "" {
		return defaultValue
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return defaultValue
	}
	return parsed
}
