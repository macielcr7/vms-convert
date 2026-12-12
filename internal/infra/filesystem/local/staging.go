package local

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	mediasvc "github.com/macielcr7/vms-convert/internal/domain/service/media"
	"github.com/macielcr7/vms-convert/internal/infra/metrics/telemetry"
)

// StageManager reserves disk space across processes sharing a staging root.
// Each stage holds an OS lock, so abandoned stages can be reclaimed without
// touching an active owner's files. All cooperating writers must use this API.
type StageManager struct {
	root     string
	maxBytes int64
}

// NewStageManager creates a manager. The root is created on first use.
func NewStageManager(root string, maxBytes int64) *StageManager {
	return &StageManager{root: root, maxBytes: maxBytes}
}

// Stage is a private, capacity-reserved staging directory.
type Stage struct {
	Path          string
	manager       *StageManager
	lock          *os.File
	releaseMetric func()
}

// LockFile can be inherited by an external writer so a crashed parent does
// not make that writer's stage appear abandoned while it is still running.
func (s *Stage) LockFile() *os.File { return s.lock }

// Acquire reserves bytes before the first write and removes only stages whose
// owner lock is no longer held. Reservations survive process crashes.
func (m *StageManager) Acquire(ctx context.Context, bytes int64) (*Stage, error) {
	if bytes <= 0 || m.maxBytes <= 0 || bytes > m.maxBytes {
		return nil, fmt.Errorf("staging reservation: %w", mediasvc.ErrStagingCapacity)
	}
	if err := os.MkdirAll(m.root, 0700); err != nil {
		return nil, fmt.Errorf("create staging root: %w", err)
	}
	rootLock, err := m.lockRoot(ctx)
	if err != nil {
		return nil, err
	}
	defer releaseLock(rootLock)
	used, err := m.reclaimAndCount()
	if err != nil {
		return nil, err
	}
	if used > m.maxBytes-bytes {
		return nil, fmt.Errorf("staging pod budget: %w", mediasvc.ErrStagingCapacity)
	}
	dir, err := os.MkdirTemp(m.root, "job-")
	if err != nil {
		return nil, err
	}
	file, err := os.OpenFile(filepath.Join(dir, "owner.lock"), os.O_CREATE|os.O_RDWR|os.O_EXCL, 0600)
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	locked, err := tryLock(file)
	if err != nil || !locked {
		_ = file.Close()
		_ = os.RemoveAll(dir)
		return nil, fmt.Errorf("lock new staging owner: %w", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "reserved"), []byte(strconv.FormatInt(bytes, 10)), 0600); err != nil {
		releaseLock(file)
		_ = os.RemoveAll(dir)
		return nil, err
	}
	return &Stage{Path: dir, manager: m, lock: file, releaseMetric: telemetry.ReserveStaging(ctx, bytes)}, nil
}

func (m *StageManager) lockRoot(ctx context.Context) (*os.File, error) {
	file, err := os.OpenFile(filepath.Join(m.root, ".staging.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	for {
		locked, err := tryLock(file)
		if err != nil {
			_ = file.Close()
			return nil, err
		}
		if locked {
			return file, nil
		}
		select {
		case <-ctx.Done():
			_ = file.Close()
			return nil, ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func (m *StageManager) reclaimAndCount() (int64, error) {
	entries, err := os.ReadDir(m.root)
	if err != nil {
		return 0, err
	}
	var used int64
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "job-") {
			continue
		}
		dir := filepath.Join(m.root, entry.Name())
		file, err := os.OpenFile(filepath.Join(dir, "owner.lock"), os.O_RDWR, 0)
		if errors.Is(err, os.ErrNotExist) {
			if err := os.RemoveAll(dir); err != nil {
				return 0, err
			}
			continue
		}
		if err != nil {
			return 0, err
		}
		locked, err := tryLock(file)
		if err != nil {
			_ = file.Close()
			return 0, err
		}
		if locked {
			releaseLock(file)
			if err := os.RemoveAll(dir); err != nil {
				return 0, err
			}
			continue
		}
		_ = file.Close()
		data, err := os.ReadFile(filepath.Join(dir, "reserved"))
		if err != nil {
			return 0, fmt.Errorf("read active stage reservation: %w", err)
		}
		n, err := strconv.ParseInt(string(data), 10, 64)
		if err != nil || n <= 0 || n > m.maxBytes-used {
			return 0, fmt.Errorf("invalid or excessive staging reservation")
		}
		used += n
	}
	return used, nil
}

// Close releases the reservation and removes its own files.
func (s *Stage) Close() error {
	if s.releaseMetric != nil {
		defer s.releaseMetric()
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	rootLock, err := s.manager.lockRoot(ctx)
	if err != nil {
		releaseLock(s.lock)
		return err
	}
	defer releaseLock(rootLock)
	releaseLock(s.lock)
	return os.RemoveAll(s.Path)
}
