package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"

	"poolballast/internal/worker"
)

func startWorker(ctx context.Context, args []string) error {
	opts := worker.Defaults()
	cfg := flags("worker")
	dsn := cfg.String("dsn", os.Getenv("BALLAST_DSN"), "catalog DSN")
	once := cfg.Bool("once", false, "perform a single bounded maintenance pass and print results")
	cfg.DurationVar(&opts.Interval, "interval", opts.Interval, "delay between passes")
	cfg.DurationVar(&opts.ActionTimeout, "action-timeout", opts.ActionTimeout, "maximum time spent on each action")
	cfg.IntVar(&opts.MergeParallel, "merge-parallel", opts.MergeParallel, "maximum simultaneous merge plans")
	cfg.Int64Var(&opts.MergePage, "merge-page", opts.MergePage, "maximum merge plans examined per pass")
	cfg.Int64Var(&opts.SweepLimit, "sweep-limit", opts.SweepLimit, "maximum records per retirement or lease pass")
	if err := cfg.Parse(args); err != nil {
		return err
	}
	store, err := openCatalog(ctx, *dsn)
	if err != nil {
		return err
	}
	defer store.Close()
	runner, err := worker.New(store, opts, slog.Default())
	if err != nil {
		return err
	}
	if !*once {
		return runner.Run(ctx)
	}
	report, err := runner.Tick(ctx)
	if encodeErr := json.NewEncoder(os.Stdout).Encode(report); encodeErr != nil {
		return encodeErr
	}
	return err
}
