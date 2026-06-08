package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// FileArtifactStorage writes artifact bytes under a backend-controlled root.
type FileArtifactStorage struct {
	root string
}

func NewFileArtifactStorage(root string) (*FileArtifactStorage, error) {
	if strings.TrimSpace(root) == "" {
		root = ".artifacts"
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(absRoot, 0o755); err != nil {
		return nil, err
	}
	return &FileArtifactStorage{root: absRoot}, nil
}

func (s *FileArtifactStorage) Save(id string, filename string, reader io.Reader) (storagePath string, sizeBytes int64, checksumSHA256 string, err error) {
	if strings.TrimSpace(id) == "" {
		return "", 0, "", fmt.Errorf("artifact id is required")
	}
	filename = sanitizeArtifactFilename(filename)
	dir := filepath.Join(s.root, id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", 0, "", err
	}
	targetPath := filepath.Join(dir, filename)
	file, err := os.Create(targetPath)
	if err != nil {
		return "", 0, "", err
	}
	defer file.Close()

	hash := sha256.New()
	sizeBytes, err = io.Copy(io.MultiWriter(file, hash), reader)
	if err != nil {
		return "", 0, "", err
	}
	relPath, err := filepath.Rel(s.root, targetPath)
	if err != nil {
		return "", 0, "", err
	}
	return filepath.ToSlash(relPath), sizeBytes, hex.EncodeToString(hash.Sum(nil)), nil
}

func (s *FileArtifactStorage) Open(storagePath string) (io.ReadCloser, error) {
	cleanPath := filepath.Clean(filepath.FromSlash(storagePath))
	fullPath := filepath.Join(s.root, cleanPath)
	if !isSubpath(s.root, fullPath) {
		return nil, fmt.Errorf("artifact path escapes storage root")
	}
	return os.Open(fullPath)
}

func sanitizeArtifactFilename(filename string) string {
	filename = strings.TrimSpace(filepath.Base(filename))
	if filename == "." || filename == string(filepath.Separator) || filename == "" {
		filename = "artifact.bin"
	}
	var builder strings.Builder
	for _, r := range filename {
		switch {
		case r >= 'a' && r <= 'z':
			builder.WriteRune(r)
		case r >= 'A' && r <= 'Z':
			builder.WriteRune(r)
		case r >= '0' && r <= '9':
			builder.WriteRune(r)
		case r == '.', r == '-', r == '_':
			builder.WriteRune(r)
		default:
			builder.WriteRune('_')
		}
	}
	clean := strings.Trim(builder.String(), "._-")
	if clean == "" {
		return "artifact.bin"
	}
	return clean
}

func isSubpath(root string, target string) bool {
	root = filepath.Clean(root)
	target = filepath.Clean(target)
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	return rel == "." || (!strings.HasPrefix(rel, ".."+string(filepath.Separator)) && rel != "..")
}
