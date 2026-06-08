package database

import (
	"log"
	"os"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"

	"hermes-backend/internal/domain/entity"
)

// ConnectDB initializes a SQLite database connection and auto-migrates schemas.
func ConnectDB() (*gorm.DB, error) {
	dbPath := os.Getenv("DB_PATH")
	if dbPath == "" {
		dbPath = "hermes.db"
	}

	db, err := gorm.Open(sqlite.Open(dbPath+"?_foreign_keys=on"), &gorm.Config{})
	if err != nil {
		return nil, err
	}

	// Auto-migrate the schemas
	err = db.AutoMigrate(
		&entity.Conversation{},
		&entity.Message{},
		&entity.Agent{},
		&entity.Task{},
		&entity.Artifact{},
		&entity.OrchestrationJob{},
		&entity.AgentUsage{},
		&entity.ScheduledJob{},
		&entity.ScheduledJobRun{},
	)
	if err != nil {
		log.Printf("Failed to auto-migrate database: %v", err)
		return nil, err
	}

	return db, nil
}
