package delivery

import (
    "crypto/hmac"
    "crypto/sha256"
    "encoding/hex"
    "strconv"
)

// Sign generates a signature for the given secret, timestamp and body.
// The signature prefix "v1=" is included.
func Sign(secret string, timestamp int64, body []byte) string {
    mac := hmac.New(sha256.New, []byte(secret))
    mac.Write([]byte(strconv.FormatInt(timestamp, 10)))
    mac.Write([]byte("."))
    mac.Write(body)
    return "v1=" + hex.EncodeToString(mac.Sum(nil))
}

// Verify checks if the provided signature matches the expected one.
func Verify(secret string, timestamp int64, body []byte, signature string) bool {
    expected := Sign(secret, timestamp, body)
    return hmac.Equal([]byte(expected), []byte(signature))
}