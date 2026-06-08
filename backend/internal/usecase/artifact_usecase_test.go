package usecase

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"strings"
	"testing"

	"hermes-backend/internal/domain/entity"
)

func TestCreateArtifactRejectsProjectZipWithMultipleRoots(t *testing.T) {
	uc := newTestArtifactUseCase()
	payload := testZipBytes(t, map[string]string{
		"project/README.md":          "# Project",
		"go-angular-hello/README.md": "# Old Project",
	})

	_, err := uc.CreateArtifactFromReader(ArtifactCreateInput{
		ConversationID: "conv-zip",
		Filename:       "project.zip",
		ArtifactType:   "zip",
		Purpose:        "Go+Angular hello world project",
	}, bytes.NewReader(payload))

	if err == nil || !strings.Contains(err.Error(), "exactly one top-level project folder") {
		t.Fatalf("err = %v, want one-top-level-folder validation error", err)
	}
}

func TestCreateArtifactRejectsProjectZipWithDependencyArtifacts(t *testing.T) {
	uc := newTestArtifactUseCase()
	payload := testZipBytes(t, map[string]string{
		"go-angular-hello/README.md":                               "# Project",
		"go-angular-hello/frontend/node_modules/pkg/index.js":      "module.exports = {}",
		"go-angular-hello/frontend/.angular/cache/17.0/state.json": "{}",
	})

	_, err := uc.CreateArtifactFromReader(ArtifactCreateInput{
		ConversationID: "conv-zip",
		Filename:       "project.zip",
		ArtifactType:   "zip",
		Purpose:        "Go+Angular hello world project",
	}, bytes.NewReader(payload))

	if err == nil || !strings.Contains(err.Error(), "forbidden generated dependency/build artifact") {
		t.Fatalf("err = %v, want forbidden generated artifact validation error", err)
	}
}

func TestCreateArtifactStoresCleanProjectZip(t *testing.T) {
	uc := newTestArtifactUseCase()
	payload := testZipBytes(t, map[string]string{
		"go-angular-hello/README.md":             "# Project",
		"go-angular-hello/backend/go.mod":        "module example.com/hello",
		"go-angular-hello/backend/main.go":       "package main",
		"go-angular-hello/frontend/package.json": `{"scripts":{"start":"ng serve"}}`,
	})

	artifact, err := uc.CreateArtifactFromReader(ArtifactCreateInput{
		ConversationID: "conv-zip",
		Filename:       "project.zip",
		ArtifactType:   "zip",
		Purpose:        "Go+Angular hello world project",
	}, bytes.NewReader(payload))

	if err != nil {
		t.Fatalf("CreateArtifactFromReader returned error: %v", err)
	}
	if artifact.Filename != "project.zip" || artifact.ArtifactType != "zip" || artifact.SizeBytes == 0 {
		t.Fatalf("artifact = %#v, want stored project.zip", artifact)
	}
}

func TestCreateArtifactAllowsGenericZipWithMultipleRoots(t *testing.T) {
	uc := newTestArtifactUseCase()
	payload := testZipBytes(t, map[string]string{
		"first.txt":  "one",
		"second.txt": "two",
	})

	artifact, err := uc.CreateArtifactFromReader(ArtifactCreateInput{
		ConversationID: "conv-zip",
		Filename:       "archive.zip",
		ArtifactType:   "zip",
		Purpose:        "manual archive upload",
	}, bytes.NewReader(payload))

	if err != nil {
		t.Fatalf("CreateArtifactFromReader returned error: %v", err)
	}
	if artifact.Filename != "archive.zip" {
		t.Fatalf("filename = %q, want archive.zip", artifact.Filename)
	}
}

func TestCreateArtifactFromBase64AcceptsWrappedDataURI(t *testing.T) {
	uc := newTestArtifactUseCase()
	body := "# รายงาน\n\nเนื้อหา"
	encoded := base64.StdEncoding.EncodeToString([]byte(body))
	wrapped := "data:text/markdown;base64,\n" + encoded[:12] + "\n " + encoded[12:]

	artifact, err := uc.CreateArtifactFromBase64(ArtifactCreateInput{
		ConversationID: "conv-report",
		Filename:       "report.md",
		ArtifactType:   "md",
		MIMEType:       "text/markdown",
	}, wrapped)
	if err != nil {
		t.Fatalf("CreateArtifactFromBase64 returned error: %v", err)
	}

	_, reader, err := uc.OpenArtifact(artifact.ID)
	if err != nil {
		t.Fatalf("OpenArtifact returned error: %v", err)
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("ReadAll returned error: %v", err)
	}
	if string(data) != body {
		t.Fatalf("stored body = %q, want %q", string(data), body)
	}
}

func newTestArtifactUseCase() *ArtifactUseCase {
	return NewArtifactUseCase(newMemoryArtifactRepo(), newMemoryArtifactStorage(), "http://backend.test")
}

func testZipBytes(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buffer bytes.Buffer
	writer := zip.NewWriter(&buffer)
	for name, body := range files {
		file, err := writer.Create(name)
		if err != nil {
			t.Fatalf("Create(%q): %v", name, err)
		}
		if _, err := file.Write([]byte(body)); err != nil {
			t.Fatalf("Write(%q): %v", name, err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close zip: %v", err)
	}
	return buffer.Bytes()
}

type memoryArtifactRepo struct {
	artifacts map[string]entity.Artifact
}

func newMemoryArtifactRepo() *memoryArtifactRepo {
	return &memoryArtifactRepo{artifacts: map[string]entity.Artifact{}}
}

func (r *memoryArtifactRepo) CreateArtifact(artifact *entity.Artifact) error {
	if artifact == nil {
		return fmt.Errorf("artifact is nil")
	}
	r.artifacts[artifact.ID] = *artifact
	return nil
}

func (r *memoryArtifactRepo) GetArtifactByID(id string) (*entity.Artifact, error) {
	artifact, ok := r.artifacts[id]
	if !ok {
		return nil, fmt.Errorf("artifact not found")
	}
	return &artifact, nil
}

func (r *memoryArtifactRepo) GetArtifactsByConversationID(conversationID string) ([]entity.Artifact, error) {
	var artifacts []entity.Artifact
	for _, artifact := range r.artifacts {
		if artifact.ConversationID == conversationID {
			artifacts = append(artifacts, artifact)
		}
	}
	return artifacts, nil
}

type memoryArtifactStorage struct {
	files map[string][]byte
}

func newMemoryArtifactStorage() *memoryArtifactStorage {
	return &memoryArtifactStorage{files: map[string][]byte{}}
}

func (s *memoryArtifactStorage) Save(id string, filename string, reader io.Reader) (string, int64, string, error) {
	data, err := io.ReadAll(reader)
	if err != nil {
		return "", 0, "", err
	}
	path := id + "/" + filename
	sum := sha256.Sum256(data)
	s.files[path] = data
	return path, int64(len(data)), hex.EncodeToString(sum[:]), nil
}

func (s *memoryArtifactStorage) Open(storagePath string) (io.ReadCloser, error) {
	data, ok := s.files[storagePath]
	if !ok {
		return nil, fmt.Errorf("artifact file not found")
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}
