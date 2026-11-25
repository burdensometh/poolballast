package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"poolballast/internal/agent"
	"poolballast/internal/catalog"
	"poolballast/internal/control"
	"poolballast/internal/wire"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "poolballast:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("choose agent, control, migrate, lab, request, put, get, disk-check or worker")
	}
	switch args[0] {
	case "agent":
		return startAgent(ctx, args[1:])
	case "control":
		return startControl(ctx, args[1:])
	case "migrate":
		return migrate(ctx, args[1:])
	case "lab":
		return startLab(ctx, args[1:])
	case "request":
		return request(ctx, args[1:])
	case "put":
		return uploadFile(ctx, args[1:])
	case "get":
		return downloadFile(ctx, args[1:])
	case "worker":
		return startWorker(ctx, args[1:])
	case "disk-check":
		return diskCheck(ctx, args[1:])
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func intEnv(key string, fallback int64) int64 {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	number, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return -1
	}
	return number
}

func flags(name string) *flag.FlagSet {
	return flag.NewFlagSet(name, flag.ContinueOnError)
}

func startAgent(ctx context.Context, args []string) error {
	cfg := flags("agent")
	address := cfg.String("listen", env("BALLAST_AGENT_LISTEN", "127.0.0.1:8101"), "local HTTP listen address")
	root := cfg.String("volume", env("BALLAST_VOLUME", "./run/arena"), "persistent arena directory")
	id := cfg.String("pool", env("BALLAST_POOL", "north"), "pool name")
	capacity := cfg.Int64("capacity", intEnv("BALLAST_CAPACITY", 16<<20), "arena capacity in bytes")
	block := cfg.Int64("block-size", intEnv("BALLAST_BLOCK_SIZE", agent.DefaultBlockSize), "allocation block size in bytes")
	if err := cfg.Parse(args); err != nil {
		return err
	}
	arena, err := agent.Open(*root, *id, *capacity, *block)
	if err != nil {
		return err
	}
	defer arena.Close()
	listener, err := net.Listen("tcp", *address)
	if err != nil {
		return err
	}
	return serve(ctx, listener, arena.Handler(), "agent "+*id)
}

func startControl(ctx context.Context, args []string) error {
	cfg := flags("control")
	address := cfg.String("listen", env("BALLAST_CONTROL_LISTEN", "127.0.0.1:8100"), "local HTTP listen address")
	dsn := cfg.String("dsn", os.Getenv("BALLAST_DSN"), "PostgreSQL connection string")
	if err := cfg.Parse(args); err != nil {
		return err
	}
	store, err := openCatalog(ctx, *dsn)
	if err != nil {
		return err
	}
	defer store.Close()
	listener, err := net.Listen("tcp", *address)
	if err != nil {
		return err
	}
	return serve(ctx, listener, control.New(store).Handler(), "control")
}

func openCatalog(ctx context.Context, dsn string) (*catalog.Store, error) {
	if dsn == "" {
		return nil, fmt.Errorf("set BALLAST_DSN to the isolated catalog database")
	}
	store, err := catalog.Open(dsn)
	if err != nil {
		return nil, err
	}
	deadline, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err = store.Migrate(deadline); err != nil {
		store.Close()
		return nil, err
	}
	return store, nil
}

func migrate(ctx context.Context, args []string) error {
	cfg := flags("migrate")
	dsn := cfg.String("dsn", os.Getenv("BALLAST_DSN"), "PostgreSQL connection string")
	if err := cfg.Parse(args); err != nil {
		return err
	}
	store, err := openCatalog(ctx, *dsn)
	if err != nil {
		return err
	}
	return store.Close()
}

func serve(ctx context.Context, l net.Listener, handler http.Handler, role string) error {
	defer l.Close()
	server := wire.Server(l.Addr().String(), handler)
	done := make(chan error, 1)
	go func() { done <- server.Serve(l) }()
	slog.Info("listening", "role", role, "address", l.Addr().String())
	select {
	case err := <-done:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		deadline, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := server.Shutdown(deadline)
		if err != nil {
			server.Close()
			return err
		}
		<-done
		return nil
	}
}
