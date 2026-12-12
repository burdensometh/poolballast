package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"poolballast/internal/catalog"
	"poolballast/internal/mover"
	"poolballast/internal/reservation"
	"poolballast/internal/wire"
)

type Config struct {
	Interval      time.Duration
	ActionTimeout time.Duration
	MergeParallel int
	MergePage     int64
	SweepLimit    int64
}

func Defaults() Config {
	return Config{
		Interval: 3 * time.Second, ActionTimeout: 20 * time.Second, MergeParallel: 2,
		MergePage: 32, SweepLimit: 25,
	}
}

func (c Config) check() error {
	switch {
	case c.Interval < 100*time.Millisecond || c.Interval > time.Hour:
		return fmt.Errorf("worker interval must be between 100 ms and 1 hour")
	case c.ActionTimeout < time.Second || c.ActionTimeout > time.Minute:
		return fmt.Errorf("worker action timeout must be between 1 second and 1 minute")
	case c.MergeParallel < 1 || c.MergeParallel > 8:
		return fmt.Errorf("choose 1–8 concurrent merge actions")
	case c.MergePage < 1 || c.MergePage > 256:
		return fmt.Errorf("choose a merge scan page between 1 and 256 plans")
	case c.SweepLimit < 1 || c.SweepLimit > 250:
		return fmt.Errorf("choose a sweep limit between 1 and 250 records")
	}
	return nil
}

type Runner struct {
	store   *catalog.Store
	merge   *mover.Service
	reserve *reservation.Service
	config  Config
	log     *slog.Logger
	now     func() time.Time

	mergeCursor string
	backoff     map[string]throttle
}

type throttle struct {
	at    time.Time
	delay time.Duration
}

type StepResult struct {
	Plan      string `json:"plan"`
	State     string `json:"state,omitempty"`
	Object    string `json:"object,omitempty"`
	ItemState string `json:"item_state,omitempty"`
	Error     string `json:"error,omitempty"`
}

type TickResult struct {
	Started          time.Time                `json:"started"`
	DurationMS       int64                    `json:"duration_ms"`
	ReservationSweep reservation.SweepResult  `json:"reservations"`
	HandoffSweep     reservation.HandoffSweep `json:"handoffs"`
	RetirementSweep  mover.Reclaimed          `json:"retirements"`
	Merges           []StepResult             `json:"merges"`
	Deferred         []string                 `json:"deferred"`
}

func New(store *catalog.Store, c Config, logger *slog.Logger) (*Runner, error) {
	if err := c.check(); err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.Default()
	}
	nodes := catalog.NewNodes(store)
	reserve := reservation.New(store, nodes)
	return &Runner{
		store: store, merge: mover.New(store, nodes).WithReservations(reserve), reserve: reserve,
		config: c, log: logger, now: time.Now, backoff: make(map[string]throttle),
	}, nil
}

// Tick runs independent sweeps concurrently. Merge items within each plan
// still use the same serialized transitions used by HTTP operators.
func (r *Runner) Tick(ctx context.Context) (TickResult, error) {
	started := r.now()
	out := TickResult{Started: started.UTC(), Merges: []StepResult{}, Deferred: []string{}}
	var jobs sync.WaitGroup
	var reservationErr, handoffErr, retirementErr error
	jobs.Add(3)
	go func() {
		defer jobs.Done()
		action, cancel := context.WithTimeout(ctx, r.config.ActionTimeout)
		defer cancel()
		out.ReservationSweep, reservationErr = r.reserve.Sweep(action, r.config.SweepLimit)
	}()
	go func() {
		defer jobs.Done()
		action, cancel := context.WithTimeout(ctx, r.config.ActionTimeout)
		defer cancel()
		out.HandoffSweep, handoffErr = r.reserve.ResumeHandoffs(action, r.config.SweepLimit)
	}()
	go func() {
		defer jobs.Done()
		action, cancel := context.WithTimeout(ctx, r.config.ActionTimeout)
		defer cancel()
		out.RetirementSweep, retirementErr = r.merge.Sweep(action, r.config.SweepLimit)
	}()
	merges, deferred, mergeErr := r.advancePage(ctx)
	jobs.Wait()
	out.Merges = merges
	out.Deferred = deferred
	out.DurationMS = r.now().Sub(started).Milliseconds()
	return out, errors.Join(
		labelError("expire reservations", reservationErr),
		labelError("resume handoffs", handoffErr),
		labelError("retry retirements", retirementErr),
		labelError("advance merges", mergeErr),
	)
}

func labelError(action string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", action, err)
}

func (r *Runner) advancePage(ctx context.Context) ([]StepResult, []string, error) {
	steps := []StepResult{}
	deferred := []string{}
	page, cancel := context.WithTimeout(ctx, r.config.ActionTimeout)
	defer cancel()
	rows, err := catalog.Plans(page, r.store.SQL(), "running", r.mergeCursor, r.config.MergePage)
	if err != nil {
		return steps, deferred, err
	}
	r.prune()
	if len(rows) == 0 {
		r.mergeCursor = ""
		return steps, deferred, nil
	}
	r.mergeCursor = rows[len(rows)-1].ID
	if int64(len(rows)) < r.config.MergePage {
		r.mergeCursor = ""
	}

	var eligible []catalog.MergePlan
	for _, plan := range rows {
		if r.backoff[plan.ID].at.After(r.now()) {
			deferred = append(deferred, plan.ID)
			continue
		}
		eligible = append(eligible, plan)
	}
	processed := r.runBatch(ctx, eligible)
	for _, result := range processed {
		if result.err == nil {
			delete(r.backoff, result.step.Plan)
		} else if ctx.Err() == nil {
			r.delay(result.step.Plan)
		}
		steps = append(steps, result.step)
	}
	return steps, deferred, ctx.Err()
}

type runResult struct {
	step StepResult
	err  error
}

func (r *Runner) runBatch(ctx context.Context, plans []catalog.MergePlan) []runResult {
	out := make([]runResult, len(plans))
	type job struct {
		index int
		plan  catalog.MergePlan
	}
	queue := make(chan job, len(plans))
	for i, plan := range plans {
		queue <- job{index: i, plan: plan}
	}
	close(queue)
	var workers sync.WaitGroup
	for range min(r.config.MergeParallel, len(plans)) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for next := range queue {
				out[next.index] = r.runOne(ctx, next.plan)
			}
		}()
	}
	workers.Wait()
	return out
}

func (r *Runner) runOne(ctx context.Context, plan catalog.MergePlan) runResult {
	result := runResult{step: StepResult{Plan: plan.ID}}
	action, cancel := context.WithTimeout(ctx, r.config.ActionTimeout)
	defer cancel()
	var step mover.Step
	step, result.err = r.merge.Advance(action, plan.ID)
	if result.err != nil {
		if wire.Is(result.err, "missing") {
			return runResult{step: StepResult{Plan: plan.ID, State: "removed"}}
		}
		result.step.Error = result.err.Error()
	}
	if step.Plan.ID != "" {
		result.step.State = step.Plan.State
	}
	if step.Item != nil {
		result.step.Object = step.Item.Object
		result.step.ItemState = step.Item.State
	}
	return result
}

func (r *Runner) delay(plan string) {
	wait := r.backoff[plan].delay
	if wait == 0 {
		wait = r.config.Interval
	}
	wait = min(wait*2, 5*time.Minute)
	r.backoff[plan] = throttle{at: r.now().Add(wait), delay: wait}
}

func (r *Runner) prune() {
	for plan, entry := range r.backoff {
		if r.now().Sub(entry.at) > 15*time.Minute {
			delete(r.backoff, plan)
		}
	}
}

func (r *Runner) Run(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return nil
		}
		result, err := r.Tick(ctx)
		if ctx.Err() != nil {
			return nil
		}
		r.report(result, err)
		wait := time.NewTimer(r.config.Interval)
		select {
		case <-ctx.Done():
			wait.Stop()
			return nil
		case <-wait.C:
		}
	}
}

func (r *Runner) report(result TickResult, err error) {
	count := len(result.ReservationSweep.Released) + len(result.RetirementSweep.Freed) + len(result.Merges)
	if err != nil {
		r.log.Warn("worker tick incomplete", "error", err, "actions", count, "milliseconds", result.DurationMS)
	} else if count != 0 {
		r.log.Info("worker tick", "actions", count, "deferred_merges", len(result.Deferred), "milliseconds", result.DurationMS)
	}
	for _, step := range result.Merges {
		if step.Error != "" {
			r.log.Warn("merge deferred", "plan", step.Plan, "phase", step.ItemState, "error", step.Error)
		} else {
			r.log.Debug("merge progressed", "plan", step.Plan, "object", step.Object, "state", step.State, "phase", step.ItemState)
		}
	}
}
