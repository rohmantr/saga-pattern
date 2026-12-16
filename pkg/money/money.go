package money

import (
	"errors"
	"math"
	"strconv"
)

var ErrOverflow = errors.New("money: arithmetic overflow")

type Amount int64

func (a Amount) Add(b Amount) (Amount, error) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, ErrOverflow
	}
	return a + b, nil
}

func (a Amount) Sub(b Amount) (Amount, error) {
	if (b > 0 && a < math.MinInt64+b) || (b < 0 && a > math.MaxInt64+b) {
		return 0, ErrOverflow
	}
	return a - b, nil
}

func (a Amount) IsNegative() bool { return a < 0 }

// String renders integer rupiah; decimal formatting belongs to the API boundary.
func (a Amount) String() string { return strconv.FormatInt(int64(a), 10) }

// MarshalJSON emits a quoted string so clients never parse money as a float.
func (a Amount) MarshalJSON() ([]byte, error) { return []byte(strconv.Quote(a.String())), nil }
