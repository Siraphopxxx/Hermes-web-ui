package repository

import (
	"hermes-backend/internal/domain/entity"
	domainRepository "hermes-backend/internal/domain/repository"

	"gorm.io/gorm"
)

// SQLiteArtifactRepository stores artifact metadata in SQLite.
type SQLiteArtifactRepository struct {
	db *gorm.DB
}

func NewSQLiteArtifactRepository(db *gorm.DB) domainRepository.ArtifactRepository {
	return &SQLiteArtifactRepository{db: db}
}

func (r *SQLiteArtifactRepository) CreateArtifact(artifact *entity.Artifact) error {
	return r.db.Create(artifact).Error
}

func (r *SQLiteArtifactRepository) GetArtifactByID(id string) (*entity.Artifact, error) {
	var artifact entity.Artifact
	if err := r.db.Where("id = ?", id).First(&artifact).Error; err != nil {
		return nil, err
	}
	return &artifact, nil
}

func (r *SQLiteArtifactRepository) GetArtifactsByConversationID(conversationID string) ([]entity.Artifact, error) {
	var artifacts []entity.Artifact
	err := r.db.
		Where("conversation_id = ?", conversationID).
		Order("created_at DESC").
		Find(&artifacts).Error
	return artifacts, err
}
