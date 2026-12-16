package money

import (
	"errors"
	"math/big"
	"testing"

	"pgregory.net/rapid"
)

// Ref: TRD-v2 A-1, NFR-INT-06. Property: Add/Sub succeed exactly when the
// exact result fits int64, and the returned Amount matches that result.
func TestArithmeticProperties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a := rapid.Int64().Draw(t, "a")
		b := rapid.Int64().Draw(t, "b")

		got, err := Amount(a).Add(Amount(b))
		check(t, "add", got, err, new(big.Int).Add(big.NewInt(a), big.NewInt(b)))

		got, err = Amount(a).Sub(Amount(b))
		check(t, "sub", got, err, new(big.Int).Sub(big.NewInt(a), big.NewInt(b)))
	})
}

func check(t *rapid.T, name string, got Amount, err error, want *big.Int) {
	t.Helper()
	if want.IsInt64() {
		if err != nil {
			t.Fatalf("%s: unexpected error %v", name, err)
		}
		if int64(got) != want.Int64() {
			t.Fatalf("%s: got %d, want %d", name, got, want.Int64())
		}
		return
	}
	if !errors.Is(err, ErrOverflow) {
		t.Fatalf("%s: got err %v, want ErrOverflow", name, err)
	}
}
