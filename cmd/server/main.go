package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/gin-gonic/gin"
	"github.com/hibiken/asynq"

	"mongo-lock-demo/internal/config"
	"mongo-lock-demo/internal/db"
	"mongo-lock-demo/internal/handler"
	"mongo-lock-demo/internal/processor"
	"mongo-lock-demo/internal/queue"
)

func main() {
	cfg := config.Load()

	database, err := db.Connect(cfg.MongoURI)
	if err != nil {
		log.Fatalf("mongodb: %v", err)
	}
	defer database.Client().Disconnect(context.Background())

	qClient := queue.NewClient(cfg.RedisAddr)
	defer qClient.Close()

	// ── Asynq worker ──────────────────────────────────────────────────────────
	// Each container instance runs its own worker pool.
	// Concurrency > 1 means multiple tasks can be picked up simultaneously,
	// but the distributed lock in processor.go ensures only one flow executes
	// at a time across all containers.
	asynqSrv := asynq.NewServer(
		asynq.RedisClientOpt{Addr: cfg.RedisAddr},
		asynq.Config{
			Concurrency: 3,
			Queues:      map[string]int{"default": 10},
		},
	)

	proc := processor.New(database, qClient)
	mux := asynq.NewServeMux()
	mux.HandleFunc(queue.TaskTypeFlowProcess, proc.ProcessFlowTask)

	go func() {
		if err := asynqSrv.Run(mux); err != nil {
			log.Printf("asynq server stopped: %v", err)
			os.Exit(1)
		}
	}()

	// ── HTTP server ───────────────────────────────────────────────────────────
	h := handler.New(database, qClient)
	r := gin.Default()

	r.POST("/trigger", h.TriggerFlow)
	r.GET("/requests/:id", h.GetRequest)
	r.GET("/lock", h.GetLock)
	r.GET("/health", func(c *gin.Context) { c.JSON(200, gin.H{"status": "ok"}) })

	go func() {
		if err := r.Run(":" + cfg.ServerPort); err != nil {
			log.Printf("http server stopped: %v", err)
			os.Exit(1)
		}
	}()

	log.Printf("server started on :%s  (mongo=%s  redis=%s)", cfg.ServerPort, cfg.MongoURI, cfg.RedisAddr)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("shutting down…")
	asynqSrv.Shutdown()
}
