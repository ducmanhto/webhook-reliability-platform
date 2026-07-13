package main

import (
    "encoding/json"
    "io"
    "log"
    "net/http"
    "os"
    "strconv"
    "time"
    "github.com/ducmanhto/webhook-reliability-platform/internal/delivery"
)

func main() {
    port := os.Getenv("PORT")
    if port == "" {
        port = "9999"
    }
    secret := os.Getenv("WEBHOOK_SECRET")
    if secret == "" {
        secret = "local_test_secret"
    }

    mux := http.NewServeMux()
    mux.HandleFunc("POST /success", func(w http.ResponseWriter, r *http.Request) {
        if !verify(r, secret) {
            w.WriteHeader(http.StatusUnauthorized)
            return
        }
        w.WriteHeader(http.StatusOK)
        json.NewEncoder(w).Encode(map[string]bool{"received": true})
    })
    mux.HandleFunc("POST /fail", func(w http.ResponseWriter, r *http.Request) {
        if !verify(r, secret) {
            w.WriteHeader(http.StatusUnauthorized)
            return
        }
        w.WriteHeader(http.StatusInternalServerError)
        json.NewEncoder(w).Encode(map[string]string{"error": "simulated failure"})
    })
    mux.HandleFunc("POST /rate-limit", func(w http.ResponseWriter, r *http.Request) {
        if !verify(r, secret) {
            w.WriteHeader(http.StatusUnauthorized)
            return
        }
        w.Header().Set("Retry-After", "10")
        w.WriteHeader(http.StatusTooManyRequests)
        json.NewEncoder(w).Encode(map[string]string{"error": "rate limited"})
    })
    mux.HandleFunc("POST /flaky", func(w http.ResponseWriter, r *http.Request) {
        if !verify(r, secret) {
            w.WriteHeader(http.StatusUnauthorized)
            return
        }
        if time.Now().UnixNano()%2 == 0 {
            w.WriteHeader(http.StatusInternalServerError)
        } else {
            w.WriteHeader(http.StatusOK)
        }
    })
    mux.HandleFunc("POST /slow", func(w http.ResponseWriter, r *http.Request) {
        if !verify(r, secret) {
            w.WriteHeader(http.StatusUnauthorized)
            return
        }
        time.Sleep(12 * time.Second)
        w.WriteHeader(http.StatusOK)
    })
    mux.HandleFunc("POST /verify", func(w http.ResponseWriter, r *http.Request) {
        if verify(r, secret) {
            w.WriteHeader(http.StatusOK)
        } else {
            w.WriteHeader(http.StatusUnauthorized)
        }
    })

    log.Printf("Receiver listening on :%s", port)
    log.Fatal(http.ListenAndServe(":"+port, mux))
}

func verify(r *http.Request, secret string) bool {
    tsStr := r.Header.Get("X-Webhook-Timestamp")
    sig := r.Header.Get("X-Webhook-Signature")
    if tsStr == "" || sig == "" {
        return false
    }
    timestamp, err := strconv.ParseInt(tsStr, 10, 64)
    if err != nil {
        return false
    }
    body, _ := io.ReadAll(r.Body)
    return delivery.Verify(secret, timestamp, body, sig)
}