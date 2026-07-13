package delivery

import (
    "crypto/rand"
    "encoding/binary"
    "time"
)

// Default delays between attempts (attempt 1 is immediate, then exponential with jitter)
var defaultDelays = []time.Duration{
    0,
    30 * time.Second,
    2 * time.Minute,
    5 * time.Minute,
    15 * time.Minute,
}

func RetryDelay(attempt int) time.Duration {
    idx := attempt - 1
    if idx < 0 {
        idx = 0
    }
    if idx >= len(defaultDelays) {
        idx = len(defaultDelays) - 1
    }
    return defaultDelays[idx] + jitter(10*time.Second)
}

func jitter(max time.Duration) time.Duration {
    if max <= 0 {
        return 0
    }
    var b [8]byte
    if _, err := rand.Read(b[:]); err != nil {
        return 0
    }
    n := binary.BigEndian.Uint64(b[:])
    return time.Duration(n % uint64(max))
}

// IsRetryableStatus determines if an HTTP status should trigger a retry
func IsRetryableStatus(status int) bool {
    switch status {
    case 408, 425, 429, 500, 502, 503, 504:
        return true
    default:
        return false
    }
}