package main

import "testing"

func TestRunFlagValidation(t *testing.T) {
	if err := run([]string{"--provider", "nope"}); err == nil {
		t.Fatal("expected invalid provider error")
	}
	if err := run([]string{"--error-rate", "2"}); err == nil {
		t.Fatal("expected invalid error-rate error")
	}
}
