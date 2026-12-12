package local

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
)

func TestStageSurvivesOwnerSIGKILLWhileChildWrites(t *testing.T) {
	if os.Getenv("VMS_STAGE_CRASH_HELPER") == "1" {
		root := os.Getenv("VMS_STAGE_CRASH_ROOT")
		stage, err := NewStageManager(root, 100).Acquire(context.Background(), 60)
		if err != nil {
			t.Fatal(err)
		}
		child := exec.Command("/bin/sh", "-c", "exec sleep 30")
		child.ExtraFiles = []*os.File{stage.LockFile()}
		if err := child.Start(); err != nil {
			t.Fatal(err)
		}
		state, _ := json.Marshal(struct {
			Path string
			PID  int
		}{stage.Path, child.Process.Pid})
		if err := os.WriteFile(filepath.Join(root, "state"), state, 0600); err != nil {
			t.Fatal(err)
		}
		time.Sleep(30 * time.Second)
		return
	}
	root := t.TempDir()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	owner := exec.Command(executable, "-test.run=^TestStageSurvivesOwnerSIGKILLWhileChildWrites$")
	owner.Env = append(os.Environ(), "VMS_STAGE_CRASH_HELPER=1", "VMS_STAGE_CRASH_ROOT="+root)
	if err := owner.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = owner.Process.Kill(); _ = owner.Wait() }()
	var state struct {
		Path string
		PID  int
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(filepath.Join(root, "state"))
		if err == nil && json.Unmarshal(data, &state) == nil && state.PID != 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if state.PID == 0 {
		t.Fatal("helper failed to start its child")
	}
	child, err := os.FindProcess(state.PID)
	if err != nil {
		t.Fatal(err)
	}
	defer child.Kill()
	if err := owner.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = owner.Wait()
	manager := NewStageManager(root, 100)
	if _, err := manager.Acquire(context.Background(), 50); !errors.Is(err, mediasvc.ErrStagingCapacity) {
		t.Fatalf("live child lost its reservation: %v", err)
	}
	if _, err := os.Stat(state.Path); err != nil {
		t.Fatalf("live child's stage removed: %v", err)
	}
	if err := child.Kill(); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		stage, err := manager.Acquire(context.Background(), 50)
		if err == nil {
			defer stage.Close()
			if _, err := os.Stat(state.Path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("abandoned stage remains: %v", err)
			}
			return
		}
		if !errors.Is(err, mediasvc.ErrStagingCapacity) {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("stage reservation not reclaimed after child exit")
}
