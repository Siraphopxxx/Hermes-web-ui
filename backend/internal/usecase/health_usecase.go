package usecase

import (
	"fmt"
	"net/http"
	"time"
)

// HealthUseCase handles the business logic for health checks.
type HealthUseCase struct {
	hermesURL string
}

// NewHealthUseCase creates a new HealthUseCase.
func NewHealthUseCase(hermesURL string) *HealthUseCase {
	return &HealthUseCase{
		hermesURL: hermesURL,
	}
}

// CheckHermesHealth checks if the Hermes Agent is reachable.
func (uc *HealthUseCase) CheckHermesHealth() (bool, error) {
	client := &http.Client{Timeout: 5 * time.Second}

	resp, err := client.Get(fmt.Sprintf("%s/health", uc.hermesURL))
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()

	return resp.StatusCode == http.StatusOK, nil
}
