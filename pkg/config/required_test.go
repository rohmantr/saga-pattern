package config

import (
	"strings"
	"testing"
)

func TestRequired(t *testing.T) {
	t.Setenv("CFG_REQ", "value")
	got, err := Required("CFG_REQ")
	if err != nil || got != "value" {
		t.Fatalf("got (%q, %v), want (value, nil)", got, err)
	}

	t.Setenv("CFG_REQ_MISSING", "")
	_, err = Required("CFG_REQ_MISSING")
	if err == nil {
		t.Fatal("want error for missing required variable, got nil")
	}
	if !strings.Contains(err.Error(), "CFG_REQ_MISSING") {
		t.Fatalf("error does not name the variable: %v", err)
	}
}
