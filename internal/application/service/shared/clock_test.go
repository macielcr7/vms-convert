package shared

import (
	"testing"
	"time"
)

func TestSystemClockNow_ReturnsUTC(t *testing.T) {
	before := time.Now().UTC().Add(-time.Second)
	got := SystemClock{}.Now()
	after := time.Now().UTC().Add(time.Second)

	if got.Location() != time.UTC {
		t.Fatalf("location=%v", got.Location())
	}
	if got.Before(before) || got.After(after) {
		t.Fatalf("got=%v before=%v after=%v", got, before, after)
	}
}
