package main

import (
	"context"
	"github.com/redis/go-redis/v9"
	"github.com/yourusername/cpaas-messaging-gateway/internal/broker"
	"github.com/yourusername/cpaas-messaging-gateway/internal/config"
	"github.com/yourusername/cpaas-messaging-gateway/internal/httpapi"
	"github.com/yourusername/cpaas-messaging-gateway/internal/store"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	cfg := config.Load()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	st, e := store.New(ctx, cfg.DatabaseURL)
	if e != nil {
		log.Fatal(e)
	}
	defer st.Close()
	rc := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	defer rc.Close()
	if e = rc.Ping(ctx).Err(); e != nil {
		log.Fatal(e)
	}
	pub := &broker.Publisher{DB: st.DB, URL: cfg.RabbitURL}
	go pub.Run(ctx)
	h := &httpapi.Handler{Store: st, Redis: rc, Limit: cfg.RateLimitPerMinute}
	srv := &http.Server{Addr: ":" + cfg.Port, Handler: h.Routes(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Printf("gateway listening on :%s", cfg.Port)
		if e := srv.ListenAndServe(); e != nil && e != http.ErrServerClosed {
			log.Fatal(e)
		}
	}()
	<-ctx.Done()
	shutdown, c := context.WithTimeout(context.Background(), 10*time.Second)
	defer c()
	_ = srv.Shutdown(shutdown)
}
