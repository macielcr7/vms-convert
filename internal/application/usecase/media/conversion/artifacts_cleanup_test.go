package conversion

import (
	"context"
	"errors"
	"reflect"
	"testing"

	conversionjob "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_job"
	mediarepo "github.com/macielcr7/vms-convert/internal/domain/repository/media"
)

func TestCleanupSupersededArtifact(t *testing.T) {
	job := conversionjob.Job{SourceFilePath: "recordings/a.dav", TargetFilePath: "recordings/a.mp4"}
	winner := generationTarget(job.TargetFilePath, 5)
	cases := []struct {
		name       string
		record     mediarepo.Record
		readErr    error
		generation uint64
		deleted    bool
		wantErr    bool
	}{
		{"lost generation", mediarepo.Record{CaptureCompleted: true, SourceFilePath: job.SourceFilePath, TargetFilePath: winner, ConversionGeneration: 5}, nil, 3, true, false},
		{"current generation", mediarepo.Record{CaptureCompleted: true, SourceFilePath: job.SourceFilePath, TargetFilePath: winner, ConversionGeneration: 5}, nil, 5, false, false},
		{"future generation", mediarepo.Record{CaptureCompleted: true, SourceFilePath: job.SourceFilePath, TargetFilePath: winner, ConversionGeneration: 5}, nil, 6, false, false},
		{"still referenced", mediarepo.Record{CaptureCompleted: true, SourceFilePath: job.SourceFilePath, TargetFilePath: generationTarget(job.TargetFilePath, 3), ConversionGeneration: 5}, nil, 3, false, false},
		{"different source", mediarepo.Record{CaptureCompleted: true, SourceFilePath: "another.dav", ConversionGeneration: 5}, nil, 3, false, false},
		{"unexpected reference", mediarepo.Record{CaptureCompleted: true, SourceFilePath: job.SourceFilePath, TargetFilePath: "other.mp4", ConversionGeneration: 5}, nil, 3, false, false},
		{"ambiguous read", mediarepo.Record{}, errors.New("unavailable"), 3, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeRepository{records: []mediarepo.Record{tc.record}, getErr: tc.readErr}
			store := &fakeFileStore{exists: map[string]bool{generationTarget(job.TargetFilePath, tc.generation): true}}
			u := ProcessJob{MediaRepository: repo, FileStore: store}
			err := u.cleanupSupersededArtifact(context.Background(), job, tc.generation)
			if (err != nil) != tc.wantErr {
				t.Fatalf("error = %v", err)
			}
			if (len(store.deleted) != 0) != tc.deleted {
				t.Fatalf("deleted = %v", store.deleted)
			}
			if tc.deleted && store.deleted[0] != generationTarget(job.TargetFilePath, tc.generation) {
				t.Fatalf("deleted = %v", store.deleted)
			}
		})
	}
}

func TestCleanupPreviousArtifactsIsBounded(t *testing.T) {
	job := conversionjob.Job{SourceFilePath: "a.dav", TargetFilePath: "a.mp4"}
	repo := &fakeRepository{records: []mediarepo.Record{{CaptureCompleted: true, SourceFilePath: job.SourceFilePath, ConversionGeneration: 10}}}
	store := &fakeFileStore{exists: map[string]bool{generationTarget(job.TargetFilePath, 9): true, generationTarget(job.TargetFilePath, 8): true}}
	u := ProcessJob{MediaRepository: repo, FileStore: store}
	if err := u.cleanupPreviousArtifacts(context.Background(), job, 10); err != nil {
		t.Fatal(err)
	}
	want := []string{generationTarget(job.TargetFilePath, 9), generationTarget(job.TargetFilePath, 8)}
	if !reflect.DeepEqual(store.deleted, want) {
		t.Fatalf("deleted = %v, want %v", store.deleted, want)
	}
}
