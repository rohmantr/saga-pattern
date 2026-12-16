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
