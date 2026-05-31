package repository

import "hermes-backend/internal/domain/entity"

// ArtifactRepository defines persistence for agent-produced artifacts.
type ArtifactRepository interface {
	CreateArtifact(artifact *entity.Artifact) error
	GetArtifactByID(id string) (*entity.Artifact, error)
	GetArtifactsByConversationID(conversationID string) ([]entity.Artifact, error)
}
