package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"raftkv/internal/api"
	"raftkv/internal/config"
	"raftkv/internal/fault"
	"raftkv/internal/raft"
	"raftkv/internal/storage"
	"raftkv/internal/transport"
)

const shutdownTimeout = 5 * time.Second

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:])
	stop()
	if err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("node", flag.ContinueOnError)
	path := flags.String("config", "", "path to the cluster JSON configuration")
	id := flags.String("id", "", "local member ID from the configuration")
	dataDir := flags.String("data-dir", "", "path to this node's data directory")
	initialize := flags.Bool("init", false, "provision a new data directory and exit")
	demo := flags.Bool("demo", false, "enable Raft fault injection endpoints")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *path == "" || *id == "" || *dataDir == "" || flags.NArg() != 0 {
		return fmt.Errorf("usage: node -config <cluster.json> -id <member-id> -data-dir <path> [-init]")
	}

	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	local, found := cfg.Member(raft.NodeID(*id))
	if !found {
		return fmt.Errorf("local node %q is not in the cluster", *id)
	}
	members := cfg.MemberIDs()
	identity := storage.Identity{ClusterID: cfg.ClusterID, NodeID: local.ID, Members: members}
	if *initialize {
		if _, err := raft.NewNode(local.ID, members); err != nil {
			return err
		}
		if err := storage.Init(ctx, *dataDir, identity); err != nil {
			return err
		}
		log.Printf("initialized node %s in %s", local.ID, *dataDir)
		return nil
	}
	store, err := storage.Open(*dataDir, identity)
	if err != nil {
		return err
	}
	defer store.Close()
	node, err := raft.RestoreNode(ctx, local.ID, members, store)
	if err != nil {
		return err
	}

	listener, err := net.Listen("tcp", local.ListenAddress)
	if err != nil {
		return fmt.Errorf("listen for %s on %s: %w", local.ID, local.ListenAddress, err)
	}
	peers := make(map[raft.NodeID]string, len(cfg.Members)-1)
	for _, member := range cfg.Members {
		if member.ID != local.ID {
			peers[member.ID] = member.RPCURL
		}
	}
	rpc := transport.NewHTTP(peers)
	defer rpc.CloseIdleConnections()
	var raftTransport raft.Transport = rpc
	var faults *fault.Transport
	if *demo {
		faults = fault.NewTransport(rpc, peers)
		raftTransport = faults
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	nodeCtx, cancelNode := context.WithCancel(ctx)
	defer cancelNode()
	server := &http.Server{
		Handler:           api.NewHandler(node, time.Duration(cfg.Timing.ClientTimeout), faults),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5*time.Second + time.Duration(cfg.Timing.ClientTimeout),
		BaseContext:       func(net.Listener) context.Context { return nodeCtx },
	}
	raftDone := make(chan error, 1)
	go func() {
		raftDone <- node.Run(nodeCtx, raftTransport, cfg.Timing.RaftTiming(), logger)
		cancelNode()
	}()

	log.Printf("node %s listening on %s", local.ID, listener.Addr())
	serveErr := serve(nodeCtx, server, listener)
	cancelNode()
	if err := errors.Join(serveErr, <-raftDone); err != nil {
		return err
	}
	log.Printf("node %s stopped", local.ID)
	return nil
}

func serve(ctx context.Context, server *http.Server, listener net.Listener) error {
	result := make(chan error, 1)
	go func() {
		err := server.Serve(listener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		result <- err
	}()

	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			closeErr := server.Close()
			return errors.Join(fmt.Errorf("graceful shutdown: %w", err), closeErr, <-result)
		}
		return <-result
	}
}
