package httpapi

import (
	"encoding/json"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/yourusername/cpaas-messaging-gateway/internal/store"
	"net"
	"net/http"
	"strings"
	"time"
)

type Handler struct {
	Store *store.Store
	Redis *redis.Client
	Limit int
}
type submitRequest struct {
	Channel   string  `json:"channel"`
	Recipient string  `json:"recipient"`
	Subject   *string `json:"subject,omitempty"`
	Body      string  `json:"body"`
}
type response map[string]any

func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { write(w, 200, response{"status": "ok"}) })
	mux.HandleFunc("POST /v1/messages", h.submit)
	mux.HandleFunc("GET /v1/messages/{id}", h.get)
	mux.HandleFunc("GET /v1/messages/{id}/events", h.events)
	return logging(mux)
}
func (h *Handler) submit(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	ip := r.RemoteAddr
	if host, _, err := net.SplitHostPort(ip); err == nil {
		ip = host
	}
	key := "rate:" + ip
	count, e := h.Redis.Eval(ctx, `local n=redis.call("INCR",KEYS[1]); if n==1 then redis.call("EXPIRE",KEYS[1],ARGV[1]) end; return n`, []string{key}, 60).Int64()
	if e != nil {
		write(w, 503, response{"error": "rate limiter unavailable"})
		return
	}
	if count > int64(h.Limit) {
		write(w, 429, response{"error": "rate limit exceeded"})
		return
	}
	idem := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idem == "" || len(idem) > 128 {
		write(w, 400, response{"error": "Idempotency-Key header is required (max 128 characters)"})
		return
	}
	var req submitRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64*1024))
	dec.DisallowUnknownFields()
	if e = dec.Decode(&req); e != nil {
		write(w, 400, response{"error": "invalid JSON payload"})
		return
	}
	req.Channel = strings.ToLower(strings.TrimSpace(req.Channel))
	req.Recipient = strings.TrimSpace(req.Recipient)
	if req.Channel != "sms" && req.Channel != "email" {
		write(w, 400, response{"error": "channel must be sms or email"})
		return
	}
	if req.Recipient == "" || len(req.Recipient) > 320 || strings.TrimSpace(req.Body) == "" || len(req.Body) > 10000 {
		write(w, 400, response{"error": "recipient and body are required; body max 10000 characters"})
		return
	}
	if req.Channel == "email" && (req.Subject == nil || strings.TrimSpace(*req.Subject) == "") {
		write(w, 400, response{"error": "subject is required for email"})
		return
	}
	m, created, e := h.Store.CreateMessage(ctx, idem, req.Channel, req.Recipient, req.Subject, req.Body)
	if e == nil && !created && (m.Channel != req.Channel || m.Recipient != req.Recipient || m.Body != req.Body || !sameSubject(m.Subject, req.Subject)) {
		write(w, 409, response{"error": "Idempotency-Key was already used with a different payload"})
		return
	}
	if e != nil {
		write(w, 500, response{"error": "could not persist message"})
		return
	}
	status := 202
	if !created {
		status = 200
	}
	write(w, status, response{"id": m.ID, "status": m.Status, "created": created, "status_url": "/v1/messages/" + m.ID})
}

func (h *Handler) get(w http.ResponseWriter, r *http.Request) {
    ctx := r.Context()

    id := r.PathValue("id")
    if _, e := uuid.Parse(id); e != nil {
        write(w, 400, response{"error": "invalid message id"})
        return
    }

    cacheKey := "message:receipt-v1:" + id

    // 1. Check Redis cache
    cached, e := h.Redis.Get(ctx, cacheKey).Result()
    if e == nil {
        var m store.Message
        if json.Unmarshal([]byte(cached), &m) == nil {
            write(w, 200, m)
            return
        }
    }

    // 2. Cache miss: fetch from PostgreSQL
    m, e := h.Store.GetMessage(ctx, id)
    if e != nil {
        write(w, 404, response{"error": "message not found"})
        return
    }

    // Cache only final states so a receipt is immediately visible.
    if m.Status != "delivered" && m.Status != "dead_letter" && m.Status != "failed" {
        write(w, 200, m)
        return
    }

    data, e := json.Marshal(m)
    if e == nil {
        _ = h.Redis.Set(ctx, cacheKey, data, 30*time.Second).Err()
    }

    write(w, 200, m)
}

func (h *Handler) events(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, e := uuid.Parse(id); e != nil {
		write(w, 400, response{"error": "invalid message id"})
		return
	}
	v, e := h.Store.Events(r.Context(), id)
	if e != nil {
		write(w, 500, response{"error": "could not fetch events"})
		return
	}
	write(w, 200, response{"events": v})
}
func write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func logging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { start := time.Now(); next.ServeHTTP(w, r); _ = start })
}

func sameSubject(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}
