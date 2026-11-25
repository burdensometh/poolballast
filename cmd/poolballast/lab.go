package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"

	"poolballast/internal/agent"
	"poolballast/internal/catalog"
	"poolballast/internal/control"
)

// Local lab starts exactly one process per storage node. It uses an existing
// database and keeps the arenas under a directory writable to the caller.
func startLab(ctx context.Context, args []string) error {
	cfg := flags("lab")
	root := cfg.String("state", env("BALLAST_STATE", "./run"), "directory for both persistent arenas")
	dsn := cfg.String("dsn", os.Getenv("BALLAST_DSN"), "connection to the pre-provisioned database")
	address := cfg.String("control", env("BALLAST_CONTROL_LISTEN", "127.0.0.1:8100"), "control address")
	north := cfg.String("north", env("BALLAST_NORTH_LISTEN", "127.0.0.1:8101"), "north agent address")
	south := cfg.String("south", env("BALLAST_SOUTH_LISTEN", "127.0.0.1:8102"), "south agent address")
	northBytes := cfg.Int64("north-bytes", 16<<20, "north arena capacity")
	southBytes := cfg.Int64("south-bytes", 16<<20, "south arena capacity")
	block := cfg.Int64("block-size", agent.DefaultBlockSize, "allocation block size")
	if err := cfg.Parse(args); err != nil {
		return err
	}
	store, err := openCatalog(ctx, *dsn)
	if err != nil {
		return err
	}
	defer store.Close()
	binary, err := os.Executable()
	if err != nil {
		return err
	}
	listen, err := net.Listen("tcp", *address)
	if err != nil {
		return err
	}
	defer listen.Close()
	nodes := catalog.NewNodes(store)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	exits := make(chan error, 3)
	var launched []*exec.Cmd
	defer func() {
		for _, proc := range launched {
			_ = proc.Process.Signal(os.Interrupt)
		}
		deadline := time.NewTimer(5 * time.Second)
		defer deadline.Stop()
		for range launched {
			select {
			case <-exits:
			case <-deadline.C:
				for _, proc := range launched {
					_ = proc.Process.Kill()
				}
				return
			}
		}
	}()
	for _, spec := range []struct {
		name, address string
		capacity      int64
	}{
		{"north", *north, *northBytes},
		{"south", *south, *southBytes},
	} {
		host, port, err := net.SplitHostPort(spec.address)
		if err != nil || (host != "127.0.0.1" && host != "localhost") || port == "0" {
			return fmt.Errorf("lab node %s must have a fixed loopback address", spec.name)
		}
		proc := exec.Command(binary, "agent", "-pool", spec.name, "-listen", spec.address,
			"-volume", filepath.Join(*root, spec.name), "-capacity", strconv.FormatInt(spec.capacity, 10),
			"-block-size", strconv.FormatInt(*block, 10))
		proc.Stdout = os.Stdout
		proc.Stderr = os.Stderr
		if err = proc.Start(); err != nil {
			return err
		}
		launched = append(launched, proc)
		go func() { exits <- proc.Wait() }()
		if err = register(ctx, nodes, spec.name, "http://"+spec.address); err != nil {
			return err
		}
	}
	terminated := make(chan error, 1)
	go func() {
		select {
		case err := <-exits:
			terminated <- fmt.Errorf("an arena process exited: %v", err)
			exits <- err
			cancel()
		case <-ctx.Done():
			terminated <- nil
		}
	}()
	err = serve(ctx, listen, control.New(store).Handler(), "lab")
	cancel()
	if agentErr := <-terminated; err == nil {
		err = agentErr
	}
	return err
}

func register(ctx context.Context, nodes *catalog.Nodes, name, address string) error {
	deadline, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		_, err := nodes.Add(deadline, name, address)
		if err == nil {
			return nil
		}
		select {
		case <-deadline.Done():
			return fmt.Errorf("register %s: %w", name, err)
		case <-time.After(80 * time.Millisecond):
		}
	}
}
