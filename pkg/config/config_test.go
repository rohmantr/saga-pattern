package config

import "testing"

func TestString(t *testing.T) {
	t.Setenv("CFG_STR", "value")
	if got := String("CFG_STR", "fallback"); got != "value" {
		t.Fatalf("got %q, want value", got)
	}
	if got := String("CFG_MISSING", "fallback"); got != "fallback" {
		t.Fatalf("got %q, want fallback", got)
	}
	t.Setenv("CFG_EMPTY", "")
	if got := String("CFG_EMPTY", "fallback"); got != "fallback" {
		t.Fatalf("empty var gave %q, want fallback", got)
	}
}

func TestInt(t *testing.T) {
	t.Setenv("CFG_INT", "8080")
	got, err := Int("CFG_INT", 1)
	if err != nil || got != 8080 {
		t.Fatalf("got (%d, %v), want (8080, nil)", got, err)
	}
	got, err = Int("CFG_MISSING", 42)
	if err != nil || got != 42 {
		t.Fatalf("got (%d, %v), want (42, nil)", got, err)
	}
	t.Setenv("CFG_BAD", "nope")
	if _, err := Int("CFG_BAD", 1); err == nil {
		t.Fatal("want error for non-numeric value, got nil")
	}
}

func TestBool(t *testing.T) {
	t.Setenv("CFG_BOOL", "true")
	got, err := Bool("CFG_BOOL", false)
	if err != nil || !got {
		t.Fatalf("got (%v, %v), want (true, nil)", got, err)
	}
	got, err = Bool("CFG_MISSING", true)
	if err != nil || !got {
		t.Fatalf("got (%v, %v), want (true, nil)", got, err)
	}
	t.Setenv("CFG_BADBOOL", "yesplease")
	if _, err := Bool("CFG_BADBOOL", true); err == nil {
		t.Fatal("want error for invalid bool, got nil")
	}
}
