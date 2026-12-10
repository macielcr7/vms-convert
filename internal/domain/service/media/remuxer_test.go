package media

import (
	"context"
	"testing"

	conversionresult "github.com/macielcr7/vms-convert/internal/domain/entity/media/conversion_result"
)

type remuxerStub struct {
	result conversionresult.Result
	input  RemuxInput
}

func (s *remuxerStub) Remux(context.Context, RemuxInput) (conversionresult.Result, error) {
	return s.result, nil
}

func (s *remuxerStub) Inspect(context.Context, string) (conversionresult.Result, error) {
	return s.result, nil
}

func TestRemuxer_InterfaceContract(t *testing.T) {
	result, err := conversionresult.New("recordings/2026/03/14/camera_42.mp4", 2048, 30)
	if err != nil {
		t.Fatalf("conversionresult.New() err=%v", err)
	}

	var remuxer Remuxer = &remuxerStub{result: result}
	got, err := remuxer.Remux(context.Background(), RemuxInput{
		SourceFilePath: "recordings/2026/03/14/camera_42.dav",
		TargetFilePath: "recordings/2026/03/14/camera_42.mp4",
	})
	if err != nil {
		t.Fatalf("Remux error: %v", err)
	}
	if got.TargetFilePath != result.TargetFilePath {
		t.Fatalf("result=%+v", got)
	}
}
