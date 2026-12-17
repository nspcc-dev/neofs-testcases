package main

import (
	"errors"
	"testing"
)

func TestParseExpiredError(t *testing.T) {
	valid, threshold, ok := parseExpiredError(errors.New("share request expired: 4 of 5 valid shares"))
	if !ok || valid != 4 || threshold != 5 {
		t.Fatalf("got (%d, %d, %v), want (4, 5, true)", valid, threshold, ok)
	}
	if _, _, ok := parseExpiredError(errors.New("other error")); ok {
		t.Fatal("expected non-matching error to return false")
	}
	if _, _, ok := parseExpiredError(nil); ok {
		t.Fatal("expected nil error to return false")
	}
}

func TestWSEndpoint(t *testing.T) {
	cases := map[string]string{
		"http://localhost:20331":     "ws://localhost:20331/ws",
		"http://localhost:20331/":    "ws://localhost:20331/ws",
		"https://node.example:30333": "wss://node.example:30333/ws",
		"ws://localhost:20331/ws":    "ws://localhost:20331/ws",
	}
	for in, want := range cases {
		if got := wsEndpoint(in); got != want {
			t.Errorf("wsEndpoint(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestParseRecordID(t *testing.T) {
	id, err := parseRecordID("0x0102030405060708090a0b0c0d0e0f10")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if id[0] != 0x01 || id[15] != 0x10 {
		t.Fatalf("unexpected bytes: %x", id)
	}
	if _, err := parseRecordID("0102"); err == nil {
		t.Fatal("expected error for short record ID")
	}
}
