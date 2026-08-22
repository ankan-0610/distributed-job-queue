package main

import (
	"log"
	"net/http"
	"os"

	"gorelay/internal/handler"
	"gorelay/internal/repository"
)

func main() {
	store := repository.NewMemoryStore()

	server := &handler.Server{Store: store}
	mux := http.NewServeMux()
	server.RegisterRoutes(mux)

	addr := os.Getenv("PORT")
	if addr == "" {
		addr = ":8080"
	}

	log.Printf("GoRelay server listening on %s", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("server failed: %v", err)
	}
}
