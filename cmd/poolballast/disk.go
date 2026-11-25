package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	"poolballast/internal/agent"
)

func diskCheck(ctx context.Context, args []string) error {
	cfg := flags("disk-check")
	root := cfg.String("volume", "", "directory of a stopped agent")
	verify := cfg.Bool("digests", false, "read and verify published bytes on disk")
	after := cfg.String("after", "", "physical token cursor")
	limit := cfg.Int("limit", 256, "maximum number of pieces to inspect")
	if err := cfg.Parse(args); err != nil {
		return err
	}
	if *root == "" || cfg.NArg() != 0 {
		return fmt.Errorf("disk-check requires -volume")
	}
	result, err := agent.Inspect(ctx, *root, agent.InspectOptions{Digest: *verify, After: *after, Limit: *limit})
	if err != nil {
		return err
	}
	out := json.NewEncoder(os.Stdout)
	out.SetIndent("", "  ")
	if err = out.Encode(result); err != nil {
		return err
	}
	if len(result.Issues) > 0 {
		return fmt.Errorf("disk-check found %d physical issues", len(result.Issues))
	}
	return nil
}
