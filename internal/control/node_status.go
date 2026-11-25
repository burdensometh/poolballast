package control

import (
	"context"
	"net/http"
	"sync"
	"time"

	"poolballast/internal/agent"
	"poolballast/internal/catalog"
	"poolballast/internal/wire"
)

type nodeStatus struct {
	Pool          string    `json:"pool"`
	State         string    `json:"state"`
	Revision      uint64    `json:"revision,omitempty"`
	Format        int       `json:"format,omitempty"`
	FileBytes     int64     `json:"file_bytes,omitempty"`
	CapacityBytes int64     `json:"capacity_bytes,omitempty"`
	ElapsedMS     int64     `json:"elapsed_ms"`
	ObservedAt    time.Time `json:"observed_at"`
	Error         string    `json:"error,omitempty"`
}

type statusReport struct {
	CatalogReady   bool         `json:"catalog_ready"`
	ObservedBefore time.Time    `json:"report_started"`
	ObservedAfter  time.Time    `json:"report_finished"`
	Nodes          []nodeStatus `json:"nodes"`
}

func (s *Server) nodeStatuses(w http.ResponseWriter, r *http.Request) error {
	started := time.Now().UTC()
	pools, err := catalog.Pools(r.Context(), s.store.SQL())
	if err != nil {
		return err
	}
	name := r.URL.Query().Get("pool")
	if name != "" {
		if !wire.Name(name) {
			return wire.Bad("invalid pool name")
		}
		pool, err := catalog.GetPool(r.Context(), s.store.SQL(), name)
		if err != nil {
			return err
		}
		pools = []catalog.Pool{pool}
	}
	if len(pools) > 32 {
		return wire.Bad("select one pool from this catalog")
	}
	nodes := s.loadNodeStatuses(r.Context(), pools)
	wire.JSON(w, 200, statusReport{
		CatalogReady: true, ObservedBefore: started, ObservedAfter: time.Now().UTC(), Nodes: nodes,
	})
	return nil
}

func (s *Server) loadNodeStatuses(ctx context.Context, pools []catalog.Pool) []nodeStatus {
	result := make([]nodeStatus, len(pools))
	type task struct {
		index int
		pool  catalog.Pool
	}
	jobs := make(chan task, len(pools))
	for i, pool := range pools {
		jobs <- task{index: i, pool: pool}
	}
	close(jobs)
	var workers sync.WaitGroup
	for range min(4, len(pools)) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for job := range jobs {
				result[job.index] = s.fetchNode(ctx, job.pool.Name)
			}
		}()
	}
	workers.Wait()
	return result
}

func (s *Server) fetchNode(ctx context.Context, name string) nodeStatus {
	started := time.Now()
	query, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	out := nodeStatus{Pool: name, State: "unavailable"}
	node, err := s.nodes.Get(query, name)
	var geometry agent.Geometry
	if err == nil {
		geometry, err = node.Geometry(query)
	}
	switch {
	case err != nil:
		out.Error = err.Error()
	case geometry.Pool != name:
		out.Error = "node reports another pool identity"
	case geometry.CapacityBytes != geometry.FileBytes:
		out.State = "unexpected_file_length"
	default:
		out.State = "ready"
	}
	out.Revision = geometry.Revision
	out.Format = geometry.Format
	out.CapacityBytes = geometry.CapacityBytes
	out.FileBytes = geometry.FileBytes
	out.ElapsedMS = time.Since(started).Milliseconds()
	out.ObservedAt = time.Now().UTC()
	return out
}
