package handler

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/gofiber/fiber/v2"

	"hermes-backend/internal/domain/entity"
	"hermes-backend/internal/usecase"
	"hermes-backend/pkg/response"
)

type ArtifactHandler struct {
	artifactUseCase *usecase.ArtifactUseCase
}

func NewArtifactHandler(artifactUseCase *usecase.ArtifactUseCase) *ArtifactHandler {
	return &ArtifactHandler{artifactUseCase: artifactUseCase}
}

type artifactJSONUpload struct {
	ConversationID string         `json:"conversation_id"`
	JobID          string         `json:"job_id,omitempty"`
	CallID         string         `json:"call_id,omitempty"`
	ParentCallID   string         `json:"parent_call_id,omitempty"`
	Round          int            `json:"round,omitempty"`
	AgentName      string         `json:"agent_name,omitempty"`
	Role           string         `json:"role,omitempty"`
	Filename       string         `json:"filename"`
	Type           string         `json:"type,omitempty"`
	MIMEType       string         `json:"mime_type,omitempty"`
	SourcePath     string         `json:"source_path,omitempty"`
	Purpose        string         `json:"purpose,omitempty"`
	Preview        string         `json:"preview,omitempty"`
	HowToRun       string         `json:"how_to_run,omitempty"`
	Status         string         `json:"status,omitempty"`
	Content        string         `json:"content,omitempty"`
	ContentBase64  string         `json:"content_base64,omitempty"`
	Metadata       map[string]any `json:"metadata,omitempty"`
}

type artifactAPIResponse struct {
	entity.Artifact
	DownloadURL string `json:"download_url,omitempty"`
}

func (h *ArtifactHandler) UploadArtifact(c *fiber.Ctx) error {
	if h.artifactUseCase == nil {
		return response.Error(c, fiber.StatusServiceUnavailable, "artifact store is not configured")
	}

	contentType := strings.ToLower(c.Get("Content-Type"))
	if strings.Contains(contentType, "application/json") {
		return h.uploadJSONArtifact(c)
	}
	return h.uploadMultipartArtifact(c)
}

func (h *ArtifactHandler) uploadJSONArtifact(c *fiber.Ctx) error {
	var req artifactJSONUpload
	if err := c.BodyParser(&req); err != nil {
		return response.Error(c, fiber.StatusBadRequest, "Invalid artifact JSON body")
	}
	input := usecase.ArtifactCreateInput{
		ConversationID: req.ConversationID,
		JobID:          req.JobID,
		CallID:         req.CallID,
		ParentCallID:   req.ParentCallID,
		Round:          req.Round,
		AgentName:      req.AgentName,
		Role:           req.Role,
		Filename:       req.Filename,
		ArtifactType:   req.Type,
		MIMEType:       req.MIMEType,
		SourcePath:     req.SourcePath,
		Purpose:        req.Purpose,
		Preview:        req.Preview,
		HowToRun:       req.HowToRun,
		Status:         req.Status,
		Metadata:       req.Metadata,
	}
	var artifact *entity.Artifact
	var err error
	if strings.TrimSpace(req.ContentBase64) != "" {
		artifact, err = h.artifactUseCase.CreateArtifactFromBase64(input, req.ContentBase64)
	} else {
		artifact, err = h.artifactUseCase.CreateArtifactFromContent(input, req.Content)
	}
	if err != nil {
		return response.Error(c, fiber.StatusBadRequest, err.Error())
	}
	return response.SuccessWithStatus(c, fiber.StatusCreated, h.artifactResponse(artifact))
}

func (h *ArtifactHandler) uploadMultipartArtifact(c *fiber.Ctx) error {
	fileHeader, err := c.FormFile("file")
	if err != nil {
		return response.Error(c, fiber.StatusBadRequest, "file field is required")
	}
	file, err := fileHeader.Open()
	if err != nil {
		return response.Error(c, fiber.StatusBadRequest, "Could not open uploaded file")
	}
	defer file.Close()

	metadata := map[string]any{}
	if rawMetadata := strings.TrimSpace(c.FormValue("metadata")); rawMetadata != "" {
		_ = json.Unmarshal([]byte(rawMetadata), &metadata)
	}
	round, _ := strconv.Atoi(c.FormValue("round"))
	input := usecase.ArtifactCreateInput{
		ConversationID: c.FormValue("conversation_id"),
		JobID:          c.FormValue("job_id"),
		CallID:         c.FormValue("call_id"),
		ParentCallID:   c.FormValue("parent_call_id"),
		Round:          round,
		AgentName:      c.FormValue("agent_name"),
		Role:           c.FormValue("role"),
		Filename:       nonEmptyFormValue(c, "filename", fileHeader.Filename),
		ArtifactType:   c.FormValue("type"),
		MIMEType:       nonEmptyFormValue(c, "mime_type", fileHeader.Header.Get("Content-Type")),
		SourcePath:     c.FormValue("source_path"),
		Purpose:        c.FormValue("purpose"),
		Preview:        c.FormValue("preview"),
		HowToRun:       c.FormValue("how_to_run"),
		Status:         c.FormValue("status"),
		Metadata:       metadata,
	}
	artifact, err := h.artifactUseCase.CreateArtifactFromReader(input, file)
	if err != nil {
		return response.Error(c, fiber.StatusBadRequest, err.Error())
	}
	return response.SuccessWithStatus(c, fiber.StatusCreated, h.artifactResponse(artifact))
}

func (h *ArtifactHandler) GetArtifact(c *fiber.Ctx) error {
	if h.artifactUseCase == nil {
		return response.Error(c, fiber.StatusServiceUnavailable, "artifact store is not configured")
	}
	artifact, err := h.artifactUseCase.GetArtifact(c.Params("id"))
	if err != nil {
		return response.Error(c, fiber.StatusNotFound, "Artifact not found")
	}
	return response.Success(c, h.artifactResponse(artifact))
}

func (h *ArtifactHandler) GetConversationArtifacts(c *fiber.Ctx) error {
	if h.artifactUseCase == nil {
		return response.Error(c, fiber.StatusServiceUnavailable, "artifact store is not configured")
	}
	artifacts, err := h.artifactUseCase.GetArtifactsByConversation(c.Params("id"))
	if err != nil {
		return response.Error(c, fiber.StatusInternalServerError, "Failed to retrieve artifacts")
	}
	items := make([]artifactAPIResponse, 0, len(artifacts))
	for index := range artifacts {
		items = append(items, h.artifactResponse(&artifacts[index]))
	}
	return response.Success(c, items)
}

func (h *ArtifactHandler) DownloadArtifact(c *fiber.Ctx) error {
	if h.artifactUseCase == nil {
		return response.Error(c, fiber.StatusServiceUnavailable, "artifact store is not configured")
	}
	artifact, reader, err := h.artifactUseCase.OpenArtifact(c.Params("id"))
	if err != nil {
		return response.Error(c, fiber.StatusNotFound, "Artifact not found")
	}
	defer reader.Close()

	data, err := io.ReadAll(reader)
	if err != nil {
		return response.Error(c, fiber.StatusInternalServerError, "Failed to read artifact")
	}
	if artifact.MIMEType != "" {
		c.Set("Content-Type", artifact.MIMEType)
	}
	c.Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", artifact.Filename))
	c.Set("Content-Length", strconv.Itoa(len(data)))
	return c.Send(data)
}

func (h *ArtifactHandler) artifactResponse(artifact *entity.Artifact) artifactAPIResponse {
	if artifact == nil {
		return artifactAPIResponse{}
	}
	return artifactAPIResponse{
		Artifact:    *artifact,
		DownloadURL: h.artifactUseCase.DownloadURL(artifact.ID),
	}
}

func nonEmptyFormValue(c *fiber.Ctx, key string, fallback string) string {
	value := strings.TrimSpace(c.FormValue(key))
	if value != "" {
		return value
	}
	return fallback
}

func decodeBase64Lenient(value string) ([]byte, error) {
	if data, err := base64.StdEncoding.DecodeString(value); err == nil {
		return data, nil
	}
	return io.ReadAll(base64.NewDecoder(base64.RawStdEncoding, strings.NewReader(value)))
}
