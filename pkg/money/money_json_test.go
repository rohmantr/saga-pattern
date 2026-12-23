package money

import (
	"encoding/json"
	"testing"
)

// Ref: ADR-006. The API boundary renders Amount as a decimal string, never a JSON number.
func TestAmountJSON(t *testing.T) {
	tests := []struct {
		amount Amount
		want   string
	}{
		{Amount(15000), `"15000"`},
		{Amount(-250), `"-250"`},
		{Amount(0), `"0"`},
	}
	for _, tt := range tests {
		got, err := json.Marshal(tt.amount)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != tt.want {
			t.Fatalf("json.Marshal(%d) = %s, want %s", tt.amount, got, tt.want)
		}
	}
	if got := Amount(15000).String(); got != "15000" {
		t.Fatalf("String = %q, want 15000", got)
	}
}

func TestAmountUnmarshalJSON(t *testing.T) {
	cases := []struct {
		raw  string
		want Amount
	}{
		{`"0"`, 0},
		{`"15000"`, 15000},
		{`"-250"`, -250},
		{`"9223372036854775807"`, 9223372036854775807},
	}
	for _, tt := range cases {
		var got Amount
		if err := json.Unmarshal([]byte(tt.raw), &got); err != nil {
			t.Errorf("Unmarshal(%s) error: %v", tt.raw, err)
			continue
		}
		if got != tt.want {
			t.Errorf("Unmarshal(%s) = %d, want %d", tt.raw, got, tt.want)
		}
	}

	for _, raw := range []string{
		`100000`, `"1.5"`, `"abc"`, `""`, `" 10"`, `null`, `true`, `"9223372036854775808"`,
	} {
		var got Amount
		if err := json.Unmarshal([]byte(raw), &got); err == nil {
			t.Errorf("Unmarshal(%s) = %d, want error", raw, got)
		}
	}
}

func TestAmountRoundTrip(t *testing.T) {
	raw, err := json.Marshal(Amount(42000))
	if err != nil {
		t.Fatal(err)
	}
	var back Amount
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatalf("round trip: %v", err)
	}
	if back != 42000 {
		t.Fatalf("round trip = %d, want 42000", back)
	}
}
