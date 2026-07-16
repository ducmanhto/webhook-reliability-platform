package delivery

import (
	"testing"
	"time"
)

func TestRetryableStatusClassification(t *testing.T) {
	retryable := []int{408, 425, 429, 500, 502, 503, 504}
	for _, status := range retryable {
		if !IsRetryableStatus(status) {
			t.Fatalf("IsRetryableStatus(%d) = false, want true", status)
		}
	}

	permanent := []int{200, 201, 204, 301, 400, 401, 403, 404, 409, 422}
	for _, status := range permanent {
		if IsRetryableStatus(status) {
			t.Fatalf("IsRetryableStatus(%d) = true, want false", status)
		}
	}
}

func TestRetryDelayUsesExpectedBaseDelaysPlusBoundedJitter(t *testing.T) {
	cases := []struct {
		attempt int
		base    time.Duration
	}{
		{attempt: -1, base: 0},
		{attempt: 0, base: 0},
		{attempt: 1, base: 0},
		{attempt: 2, base: 30 * time.Second},
		{attempt: 3, base: 2 * time.Minute},
		{attempt: 4, base: 5 * time.Minute},
		{attempt: 5, base: 15 * time.Minute},
		{attempt: 99, base: 15 * time.Minute},
	}
	for _, tc := range cases {
		got := RetryDelay(tc.attempt)
		if got < tc.base || got >= tc.base+10*time.Second {
			t.Fatalf("RetryDelay(%d) = %s, want in [%s, %s)", tc.attempt, got, tc.base, tc.base+10*time.Second)
		}
	}
}
