package usecase

import (
	"archive/zip"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"hermes-backend/internal/domain/entity"
	"hermes-backend/internal/domain/repository"

	"github.com/google/uuid"
)

const (
	defaultArtifactUploadLimitBytes = 64 * 1024 * 1024
	artifactPreviewLimitRunes       = 2400
)

// ArtifactStorage abstracts the byte store used by artifact metadata.
type ArtifactStorage interface {
	Save(id string, filename string, reader io.Reader) (storagePath string, sizeBytes int64, checksumSHA256 string, err error)
	Open(storagePath string) (io.ReadCloser, error)
}

type ArtifactCreateInput struct {
	ConversationID string
	JobID          string
	CallID         string
	ParentCallID   string
	Round          int
	AgentName      string
	Role           string
	Filename       string
	ArtifactType   string
	MIMEType       string
	SourcePath     string
	Purpose        string
	Preview        string
	HowToRun       string
	Status         string
	Metadata       map[string]any
}

// ArtifactUseCase manages durable file artifacts produced by agents.
type ArtifactUseCase struct {
	repo          repository.ArtifactRepository
	storage       ArtifactStorage
	publicBaseURL string
	uploadLimit   int64
}

func NewArtifactUseCase(repo repository.ArtifactRepository, storage ArtifactStorage, publicBaseURL string) *ArtifactUseCase {
	return &ArtifactUseCase{
		repo:          repo,
		storage:       storage,
		publicBaseURL: strings.TrimRight(strings.TrimSpace(publicBaseURL), "/"),
		uploadLimit:   defaultArtifactUploadLimitBytes,
	}
}

func (uc *ArtifactUseCase) CreateArtifactFromReader(input ArtifactCreateInput, reader io.Reader) (*entity.Artifact, error) {
	if uc == nil || uc.repo == nil || uc.storage == nil {
		return nil, fmt.Errorf("artifact storage is not configured")
	}
	if strings.TrimSpace(input.ConversationID) == "" {
		return nil, fmt.Errorf("conversation_id is required")
	}
	filename := artifactFilename(input)
	artifactID := uuid.New().String()
	limited := io.LimitReader(reader, uc.uploadLimit+1)
	var buffer bytes.Buffer
	written, err := io.Copy(&buffer, limited)
	if err != nil {
		return nil, err
	}
	if written > uc.uploadLimit {
		return nil, fmt.Errorf("artifact exceeds upload limit of %d bytes", uc.uploadLimit)
	}
	payload := buffer.Bytes()
	mimeType := nonEmptyString(input.MIMEType, detectArtifactMIME(filename, input.ArtifactType, payload))
	if err := validateArtifactPayload(input, filename, mimeType, payload); err != nil {
		return nil, err
	}
	storagePath, sizeBytes, checksum, err := uc.storage.Save(artifactID, filename, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	now := time.Now()
	metadata := "{}"
	if len(input.Metadata) > 0 {
		if data, err := json.Marshal(input.Metadata); err == nil && len(data) > 0 {
			metadata = string(data)
		}
	}
	artifact := &entity.Artifact{
		ID:             artifactID,
		ConversationID: input.ConversationID,
		JobID:          input.JobID,
		CallID:         input.CallID,
		ParentCallID:   input.ParentCallID,
		Round:          input.Round,
		AgentName:      input.AgentName,
		Role:           input.Role,
		Filename:       filename,
		ArtifactType:   nonEmptyString(input.ArtifactType, inferArtifactTypeFromFilename(filename)),
		MIMEType:       mimeType,
		SizeBytes:      sizeBytes,
		ChecksumSHA256: checksum,
		StoragePath:    storagePath,
		SourcePath:     input.SourcePath,
		Purpose:        input.Purpose,
		Preview:        nonEmptyString(input.Preview, artifactPreview(payload, mimeType)),
		HowToRun:       input.HowToRun,
		Status:         nonEmptyString(input.Status, "done"),
		Metadata:       metadata,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	if err := uc.repo.CreateArtifact(artifact); err != nil {
		return nil, err
	}
	return artifact, nil
}

func (uc *ArtifactUseCase) CreateArtifactFromContent(input ArtifactCreateInput, content string) (*entity.Artifact, error) {
	return uc.CreateArtifactFromReader(input, strings.NewReader(content))
}

func (uc *ArtifactUseCase) CreateArtifactFromBase64(input ArtifactCreateInput, contentBase64 string) (*entity.Artifact, error) {
	data, err := decodeArtifactBase64Lenient(contentBase64)
	if err != nil {
		return nil, err
	}
	return uc.CreateArtifactFromReader(input, bytes.NewReader(data))
}

func (uc *ArtifactUseCase) GetArtifact(id string) (*entity.Artifact, error) {
	if uc == nil || uc.repo == nil {
		return nil, fmt.Errorf("artifact repository is not configured")
	}
	return uc.repo.GetArtifactByID(id)
}

func (uc *ArtifactUseCase) GetArtifactsByConversation(conversationID string) ([]entity.Artifact, error) {
	if uc == nil || uc.repo == nil {
		return nil, fmt.Errorf("artifact repository is not configured")
	}
	if strings.TrimSpace(conversationID) == "" {
		return []entity.Artifact{}, nil
	}
	return uc.repo.GetArtifactsByConversationID(conversationID)
}

func (uc *ArtifactUseCase) OpenArtifact(id string) (*entity.Artifact, io.ReadCloser, error) {
	artifact, err := uc.GetArtifact(id)
	if err != nil {
		return nil, nil, err
	}
	if uc.storage == nil {
		return nil, nil, fmt.Errorf("artifact storage is not configured")
	}
	reader, err := uc.storage.Open(artifact.StoragePath)
	if err != nil {
		return nil, nil, err
	}
	return artifact, reader, nil
}

func (uc *ArtifactUseCase) DownloadURL(id string) string {
	if uc == nil || strings.TrimSpace(id) == "" {
		return ""
	}
	path := "/api/artifacts/" + id + "/download"
	if uc.publicBaseURL == "" {
		return path
	}
	return uc.publicBaseURL + path
}

func (uc *ArtifactUseCase) PublicBaseURL() string {
	if uc == nil {
		return ""
	}
	return uc.publicBaseURL
}

func decodeArtifactBase64Lenient(value string) ([]byte, error) {
	clean := strings.TrimSpace(value)
	if comma := strings.Index(clean, ","); comma >= 0 && strings.Contains(strings.ToLower(clean[:comma]), "base64") {
		clean = clean[comma+1:]
	}
	clean = strings.NewReplacer("\n", "", "\r", "", "\t", "", " ", "").Replace(clean)
	if clean == "" {
		return nil, fmt.Errorf("content_base64 is empty")
	}
	if data, err := base64.StdEncoding.DecodeString(clean); err == nil {
		return data, nil
	}
	if data, err := base64.RawStdEncoding.DecodeString(clean); err == nil {
		return data, nil
	}
	if data, err := base64.URLEncoding.DecodeString(clean); err == nil {
		return data, nil
	}
	return base64.RawURLEncoding.DecodeString(clean)
}

func artifactFilename(input ArtifactCreateInput) string {
	filename := strings.TrimSpace(input.Filename)
	if filename == "" {
		filename = strings.TrimSpace(input.SourcePath)
	}
	if filename == "" {
		ext := artifactExtension(input.ArtifactType, input.MIMEType)
		return "artifact" + ext
	}
	filename = filepath.Base(filename)
	if filepath.Ext(filename) == "" {
		filename += artifactExtension(input.ArtifactType, input.MIMEType)
	}
	return filename
}

func artifactExtension(artifactType string, mimeType string) string {
	switch strings.ToLower(strings.TrimSpace(artifactType)) {
	case "html":
		return ".html"
	case "css":
		return ".css"
	case "javascript", "js":
		return ".js"
	case "typescript", "ts":
		return ".ts"
	case "json", "dataset":
		return ".json"
	case "csv":
		return ".csv"
	case "markdown", "md", "report":
		return ".md"
	case "png":
		return ".png"
	case "jpg", "jpeg":
		return ".jpg"
	case "pdf":
		return ".pdf"
	case "docx":
		return ".docx"
	case "zip":
		return ".zip"
	}
	if exts, err := mime.ExtensionsByType(mimeType); err == nil && len(exts) > 0 {
		return exts[0]
	}
	return ".bin"
}

func detectArtifactMIME(filename string, artifactType string, payload []byte) string {
	if strings.TrimSpace(filename) != "" {
		if mimeType := mime.TypeByExtension(filepath.Ext(filename)); mimeType != "" {
			return mimeType
		}
	}
	switch strings.ToLower(strings.TrimSpace(artifactType)) {
	case "html":
		return "text/html; charset=utf-8"
	case "css":
		return "text/css; charset=utf-8"
	case "javascript", "js":
		return "text/javascript; charset=utf-8"
	case "typescript", "ts":
		return "text/plain; charset=utf-8"
	case "json", "dataset":
		return "application/json"
	case "csv":
		return "text/csv; charset=utf-8"
	case "markdown", "md", "report":
		return "text/markdown; charset=utf-8"
	}
	if len(payload) > 0 {
		if len(payload) > 512 {
			payload = payload[:512]
		}
		return http.DetectContentType(payload)
	}
	return "application/octet-stream"
}

func artifactPreview(payload []byte, mimeType string) string {
	if len(payload) == 0 {
		return ""
	}
	lowerMIME := strings.ToLower(mimeType)
	if !strings.HasPrefix(lowerMIME, "text/") &&
		!strings.Contains(lowerMIME, "json") &&
		!strings.Contains(lowerMIME, "xml") &&
		!strings.Contains(lowerMIME, "javascript") {
		return fmt.Sprintf("Binary artifact, %s bytes", strconv.Itoa(len(payload)))
	}
	return truncateRunes(string(payload), artifactPreviewLimitRunes)
}

func inferArtifactTypeFromFilename(filename string) string {
	ext := strings.ToLower(filepath.Ext(filename))
	switch ext {
	case ".html", ".htm":
		return "html"
	case ".css":
		return "css"
	case ".js", ".mjs", ".cjs":
		return "javascript"
	case ".ts":
		return "typescript"
	case ".json":
		return "json"
	case ".csv":
		return "csv"
	case ".md", ".markdown":
		return "markdown"
	case ".png":
		return "image"
	case ".jpg", ".jpeg", ".webp", ".gif":
		return "image"
	case ".pdf":
		return "pdf"
	case ".docx":
		return "docx"
	case ".zip":
		return "zip"
	default:
		return strings.TrimPrefix(ext, ".")
	}
}

func validateArtifactPayload(input ArtifactCreateInput, filename string, mimeType string, payload []byte) error {
	if !artifactLooksLikeZip(filename, input.ArtifactType, mimeType) {
		return nil
	}
	if !projectZipValidationRequested(input, filename) {
		return nil
	}
	return validateProjectZipPayload(filename, payload)
}

func artifactLooksLikeZip(filename string, artifactType string, mimeType string) bool {
	lowerType := strings.ToLower(strings.TrimSpace(artifactType))
	lowerMIME := strings.ToLower(strings.TrimSpace(mimeType))
	return filepath.Ext(strings.ToLower(strings.TrimSpace(filename))) == ".zip" ||
		lowerType == "zip" ||
		strings.Contains(lowerMIME, "zip") ||
		strings.Contains(lowerMIME, "compressed")
}

func projectZipValidationRequested(input ArtifactCreateInput, filename string) bool {
	probe := strings.ToLower(strings.Join([]string{
		filename,
		input.Filename,
		input.SourcePath,
		input.Purpose,
		input.HowToRun,
	}, " "))
	markers := []string{
		"project",
		"repo",
		"repository",
		"source",
		"golang",
		"go+",
		"go +",
		"angular",
		"hello world",
		"workspace",
	}
	for _, marker := range markers {
		if strings.Contains(probe, marker) {
			return true
		}
	}
	return false
}

func validateProjectZipPayload(filename string, payload []byte) error {
	reader, err := zip.NewReader(bytes.NewReader(payload), int64(len(payload)))
	if err != nil {
		return fmt.Errorf("invalid project zip %q: %w", filename, err)
	}
	if len(reader.File) == 0 {
		return fmt.Errorf("project zip %q is empty", filename)
	}

	roots := map[string]bool{}
	for _, file := range reader.File {
		entry := cleanZipEntryPath(file.Name)
		if entry == "" {
			continue
		}
		if zipEntryHasTraversal(entry) {
			return fmt.Errorf("project zip %q contains unsafe path %q", filename, file.Name)
		}
		if forbidden := forbiddenProjectZipEntry(entry); forbidden != "" {
			return fmt.Errorf("project zip %q contains forbidden generated dependency/build artifact %q", filename, forbidden)
		}
		root := strings.Split(entry, "/")[0]
		if root != "" {
			roots[root] = true
		}
	}
	rootList := sortedZipRoots(roots)
	if len(rootList) == 0 {
		return fmt.Errorf("project zip %q has no files", filename)
	}
	if len(rootList) != 1 {
		return fmt.Errorf("project zip %q must contain exactly one top-level project folder; found %s", filename, strings.Join(rootList, ", "))
	}
	return nil
}

func cleanZipEntryPath(value string) string {
	cleaned := strings.ReplaceAll(strings.TrimSpace(value), "\\", "/")
	cleaned = strings.TrimLeft(cleaned, "/")
	for strings.HasPrefix(cleaned, "./") {
		cleaned = strings.TrimPrefix(cleaned, "./")
	}
	return strings.Trim(cleaned, "/")
}

func zipEntryHasTraversal(entry string) bool {
	for _, segment := range strings.Split(entry, "/") {
		if segment == ".." {
			return true
		}
	}
	return false
}

func forbiddenProjectZipEntry(entry string) string {
	lower := strings.ToLower(cleanZipEntryPath(entry))
	forbiddenSegments := map[string]bool{
		".git":         true,
		"node_modules": true,
		"vendor":       true,
		"dist":         true,
		"build":        true,
		"coverage":     true,
	}
	for _, segment := range strings.Split(lower, "/") {
		if forbiddenSegments[segment] {
			return entry
		}
	}
	if strings.Contains(lower, "/.angular/cache/") ||
		strings.HasSuffix(lower, "/.angular/cache") ||
		strings.HasSuffix(lower, "/package-lock.json") ||
		strings.HasSuffix(lower, "/yarn.lock") ||
		strings.HasSuffix(lower, "/pnpm-lock.yaml") {
		return entry
	}
	return ""
}

func sortedZipRoots(roots map[string]bool) []string {
	list := make([]string, 0, len(roots))
	for root := range roots {
		list = append(list, root)
	}
	sort.Strings(list)
	return list
}
