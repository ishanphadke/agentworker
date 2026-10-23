package main

import (
	"strings"
	"testing"
	"time"

	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/permissions"
)

// Every command that runs a graph builds its table through dispatchTable,
// so the model bounds the environment sets reach the runner there, and a
// value that cannot be read stops the command rather than quietly running
// on the default.
func TestTheTableTakesTheModelTimeoutsFromTheEnvironment(t *testing.T) {
	t.Setenv(models.FirstTokenTimeoutEnv, "20m")
	t.Setenv(models.IdleTimeoutEnv, "90s")
	model := &models.Runner{}
	if _, err := registryOver(permissions.RuleSet{}, discardRecorder{}, model, nil, nil, "", "", nil); err != nil {
		t.Fatalf("registryOver: %v", err)
	}
	if want := (models.Timeouts{FirstToken: 20 * time.Minute, Idle: 90 * time.Second}); model.Timeouts != want {
		t.Errorf("Timeouts = %+v, want %+v", model.Timeouts, want)
	}

	t.Setenv(models.IdleTimeoutEnv, "soon")
	_, err := registryOver(permissions.RuleSet{}, discardRecorder{}, &models.Runner{}, nil, nil, "", "", nil)
	if err == nil || !strings.Contains(err.Error(), models.IdleTimeoutEnv) {
		t.Errorf("err = %v, want a refusal naming %s", err, models.IdleTimeoutEnv)
	}
}
