package money

import (
	"errors"
	"math"
	"testing"
)

func TestAddSub(t *testing.T) {
	tests := []struct {
		name string
		op   string
		a, b Amount
		want Amount
	}{
		{"zero", "add", 0, 0, 0},
		{"simple add", "add", 15000, 7500, 22500},
		{"add negative", "add", 10000, -3000, 7000},
		{"simple sub", "sub", 15000, 7500, 7500},
		{"sub to negative", "sub", 100, 250, -150},
		{"max", "add", math.MaxInt64 - 1, 1, math.MaxInt64},
		{"min", "sub", math.MinInt64 + 1, 1, math.MinInt64},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got Amount
			var err error
			if tt.op == "add" {
				got, err = tt.a.Add(tt.b)
			} else {
				got, err = tt.a.Sub(tt.b)
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("got %d, want %d", got, tt.want)
			}
		})
	}
}

// Ref: TRD-v2 A-1, NFR-INT-06.
func TestOverflow(t *testing.T) {
	tests := []struct {
		name string
		fn   func() (Amount, error)
	}{
		{"add above max", func() (Amount, error) { return Amount(math.MaxInt64).Add(1) }},
		{"add below min", func() (Amount, error) { return Amount(math.MinInt64).Add(-1) }},
		{"sub below min", func() (Amount, error) { return Amount(math.MinInt64).Sub(1) }},
		{"sub above max", func() (Amount, error) { return Amount(math.MaxInt64).Sub(-1) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.fn()
			if !errors.Is(err, ErrOverflow) {
				t.Fatalf("got err %v, want ErrOverflow", err)
			}
			if got != 0 {
				t.Fatalf("got %d on error, want 0", got)
			}
		})
	}
}

// Ref: TRD-v2 A-1.
func TestIsNegative(t *testing.T) {
	if Amount(-1).IsNegative() != true {
		t.Fatal("Amount(-1).IsNegative() = false")
	}
	if Amount(0).IsNegative() {
		t.Fatal("Amount(0).IsNegative() = true")
	}
}
