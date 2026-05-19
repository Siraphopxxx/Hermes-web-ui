package errors

import "errors"

var (
	// ErrNotFound is returned when a resource is not found.
	ErrNotFound = errors.New("resource not found")

	// ErrTimeout is returned when an operation times out.
	ErrTimeout = errors.New("operation timed out")

	// ErrAIServiceUnavailable is returned when the AI service is unreachable.
	ErrAIServiceUnavailable = errors.New("AI service is unavailable")

	// ErrInvalidInput is returned when the input data is invalid.
	ErrInvalidInput = errors.New("invalid input data")

	// ErrInternalServer is returned for unexpected server errors.
	ErrInternalServer = errors.New("internal server error")
)
