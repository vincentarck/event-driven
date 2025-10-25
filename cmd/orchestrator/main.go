package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	"github.com/vincentarck/workflow-orchestrator/internal/api"
	"github.com/vincentarck/workflow-orchestrator/internal/persistence"
	"github.com/vincentarck/workflow-orchestrator/internal/queue"
)

func mustEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	_ = godotenv.Load()

	dsn := mustEnv("DB_DSN", "postgres://edw:edwpass@postgres:5432/edw?sslmode=disable")
	httpAddr := mustEnv("HTTP_ADDR", ":8080")
	callbackBase := mustEnv("CALLBACK_BASE_URL", "http://orchestrator:8080")
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		log.Fatalf("db connect failed: %v", err)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		log.Fatalf("db ping failed: %v", err)
	}

	queries := persistence.New(pool)
	var pub *queue.Publisher
	var err2 error
	rmqURL := mustEnv("RABBITMQ_URL", "amqp://edw:edwpass@rabbitmq:5672/")
	for i := 0; i < 20; i++ { // retry ~10s
		pub, err2 = queue.NewPublisher(rmqURL)
		if err2 == nil {
			break
		}
		log.Printf("queue connect retry %d: %v", i+1, err2)
		time.Sleep(500 * time.Millisecond)
	}
	if err2 != nil {
		log.Fatalf("queue connect failed: %v", err2)
	}
	defer pub.Close()

	app := &api.App{DB: pool, Queries: queries, Publisher: pub, BaseURL: callbackBase}
	srv := &http.Server{Addr: httpAddr, Handler: app.Routes(), ReadHeaderTimeout: 5 * time.Second}
	log.Printf("orchestrator listening on %s", httpAddr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("http server error: %v", err)
	}
}
