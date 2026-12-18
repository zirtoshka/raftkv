package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"raftkv/internal/config"
	"raftkv/internal/gateway"
	"raftkv/internal/raft"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx)
	stop()
	if err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	path := flag.String("config", "", "path to the cluster JSON configuration")
	listen := flag.String("listen", ":8080", "HTTP listen address")
	timeout := flag.Duration("timeout", 5*time.Second, "total deadline for discovery and retries")
	attempt := flag.Duration("attempt-timeout", 900*time.Millisecond, "deadline for one attempt at the leader")
	demo := flag.Bool("demo", false, "enable dashboard fault controls")
	flag.Parse()
	if *path == "" || flag.NArg() != 0 || *attempt <= 0 || *timeout < *attempt {
		return errors.New("provide -config and timeouts with 0 < attempt-timeout <= timeout")
	}
	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	peers := make(map[raft.NodeID]string, len(cfg.Members))
	for _, member := range cfg.Members {
		if _, exists := peers[member.ID]; exists || member.ID == "" {
			return fmt.Errorf("invalid or duplicate member ID %q", member.ID)
		}
		peers[member.ID] = member.RPCURL
	}
	if len(peers) != 3 && len(peers) != 5 {
		return fmt.Errorf("expected 3 or 5 members, got %d", len(peers))
	}
	g := gateway.New(peers, time.Duration(cfg.Timing.RPCTimeout), *attempt, *timeout)
	if *demo {
		g.EnableDemo()
	}
	defer g.CloseIdleConnections()
	server := &http.Server{
		Addr: *listen, Handler: g.Handler(),
		ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 5*time.Second + *timeout, IdleTimeout: 30 * time.Second,
	}
	result := make(chan error, 1)
	go func() { result <- server.ListenAndServe() }()
	log.Printf("gateway listening on %s", *listen)
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		deadline, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(deadline); err != nil {
			_ = server.Close()
			return err
		}
		return nil
	}
}
