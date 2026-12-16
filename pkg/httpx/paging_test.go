package httpx

import (
	"errors"
	"testing"
)

func TestLimit(t *testing.T) {
	tests := []struct {
		raw     string
		want    int
		wantErr error
	}{
		{"", DefaultPageLimit, nil},
		{"1", 1, nil},
		{"200", 200, nil},
		{"0", 0, ErrInvalidLimit},
		{"201", 0, ErrInvalidLimit},
		{"-5", 0, ErrInvalidLimit},
		{"abc", 0, ErrInvalidLimit},
	}
	for _, tt := range tests {
		got, err := Limit(tt.raw)
		if !errors.Is(err, tt.wantErr) {
			t.Errorf("Limit(%q) err = %v, want %v", tt.raw, err, tt.wantErr)
			continue
		}
		if got != tt.want {
			t.Errorf("Limit(%q) = %d, want %d", tt.raw, got, tt.want)
		}
	}
}

func TestCursorRoundTrip(t *testing.T) {
	for _, id := range []int64{1, 42, 1 << 40} {
		got, err := DecodeCursor(EncodeCursor(id))
		if err != nil {
			t.Fatalf("decode %d: %v", id, err)
		}
		if got == nil || *got != id {
			t.Errorf("round trip %d = %v", id, got)
		}
	}
}

func TestDecodeCursorInvalid(t *testing.T) {
	for _, raw := range []string{"%%%", "YWJj", "LTE", "MA"} {
		if _, err := DecodeCursor(raw); !errors.Is(err, ErrInvalidCursor) {
			t.Errorf("DecodeCursor(%q) err = %v, want ErrInvalidCursor", raw, err)
		}
	}
}
