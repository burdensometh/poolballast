package control

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"poolballast/internal/audit"
	"poolballast/internal/catalog"
	"poolballast/internal/deposit"
	"poolballast/internal/mover"
	"poolballast/internal/reservation"
	"poolballast/internal/wire"
)

type Server struct {
	store       *catalog.Store
	nodes       *catalog.Nodes
	upload      *deposit.Service
	reservation *reservation.Service
	move        *mover.Service
	audit       *audit.Service
}

func New(store *catalog.Store) *Server {
	nodes := catalog.NewNodes(store)
	r := reservation.New(store, nodes)
	return &Server{store: store, nodes: nodes, reservation: r, upload: deposit.New(store, nodes, r),
		move: mover.New(store, nodes).WithReservations(r), audit: audit.New(store, nodes)}
}

func (s *Server) Handler() http.Handler {
	m := http.NewServeMux()
	wire.Handle(m, "GET /health", s.health)
	wire.Handle(m, "GET /v1/pools", s.pools)
	wire.Handle(m, "GET /v1/node-status", s.nodeStatuses)
	wire.Handle(m, "POST /v1/pools", s.poolAdd)
	wire.Handle(m, "GET /v1/pools/{pool}/inventory", s.inventory)
	wire.Handle(m, "GET /v1/pools/{pool}/audit", s.report)
	wire.Handle(m, "GET /v1/pools/{pool}/scrub", s.scrub)
	wire.Handle(m, "GET /v1/pools/{pool}/activity", s.activity)
	wire.Handle(m, "GET /v1/pools/{pool}/geometry", s.geometry)
	wire.Handle(m, "GET /v1/pools/{pool}/space", s.space)
	wire.Handle(m, "GET /v1/pools/{pool}/evidence/{token}", s.evidence)
	wire.Handle(m, "POST /v1/quotes", s.quote)
	wire.Handle(m, "POST /v1/reservations", s.reserve)
	wire.Handle(m, "GET /v1/reservations", s.reservationQueue)
	wire.Handle(m, "GET /v1/reservations/{id}", s.reservationGet)
	wire.Handle(m, "DELETE /v1/reservations/{id}", s.release)
	wire.Handle(m, "PUT /v1/reservations/{id}/chunks", s.append)
	wire.Handle(m, "POST /v1/reservations/{id}/handoff", s.handoff)
	wire.Handle(m, "POST /v1/reservations/{id}/confirm", s.confirm)
	wire.Handle(m, "GET /v1/objects", s.objects)
	wire.Handle(m, "GET /v1/objects/{name}", s.object)
	wire.Handle(m, "GET /v1/objects/{name}/bytes", s.read)
	wire.Handle(m, "DELETE /v1/objects/{name}", s.delete)
	wire.Handle(m, "POST /v1/merges", s.mergeStart)
	wire.Handle(m, "GET /v1/merges", s.plans)
	wire.Handle(m, "GET /v1/merges/{id}", s.merge)
	wire.Handle(m, "GET /v1/merges/{id}/overview", s.mergeOverview)
	wire.Handle(m, "GET /v1/merges/{id}/items", s.items)
	wire.Handle(m, "POST /v1/merges/{id}/advance", s.advance)
	wire.Handle(m, "POST /v1/merges/{id}/handoff-uploads", s.handoffUploads)
	wire.Handle(m, "POST /v1/sweeps/reservations", s.reservationSweep)
	wire.Handle(m, "POST /v1/sweeps/handoffs", s.handoffSweep)
	wire.Handle(m, "POST /v1/sweeps/retirements", s.retirementSweep)
	wire.Handle(m, "GET /v1/retirements", s.retirementPage)
	wire.Handle(m, "GET /v1/retirements/{token}", s.retirement)
	wire.Handle(m, "GET /v1/events", s.events)
	active := make(chan struct{}, 16)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case active <- struct{}{}:
			defer func() { <-active }()
		case <-r.Context().Done():
			wire.Error(w, r.Context().Err())
			return
		default:
			wire.Error(w, wire.Err(429, "busy", "control request limit reached"))
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 40*time.Second)
		defer cancel()
		m.ServeHTTP(w, r.WithContext(ctx))
	})
}

func result[T any](w http.ResponseWriter, status int, data T, err error) error {
	if err == nil {
		wire.JSON(w, status, data)
	}
	return err
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) error {
	if err := s.store.Ping(r.Context()); err != nil {
		return wire.Unavailable("catalog not responding")
	}
	wire.JSON(w, 200, map[string]string{"role": "control", "status": "ready"})
	return nil
}

func (s *Server) pools(w http.ResponseWriter, r *http.Request) error {
	value, err := catalog.Pools(r.Context(), s.store.SQL())
	return result(w, 200, value, err)
}

func (s *Server) poolAdd(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Name     string `json:"name"`
		Endpoint string `json:"endpoint"`
	}
	if err := wire.Decode(w, r, &req); err != nil {
		return err
	}
	value, err := s.nodes.Add(r.Context(), req.Name, req.Endpoint)
	return result(w, 200, value, err)
}

func (s *Server) inventory(w http.ResponseWriter, r *http.Request) error {
	node, err := s.nodes.Get(r.Context(), r.PathValue("pool"))
	if err != nil {
		return err
	}
	value, err := node.Inventory(r.Context())
	return result(w, 200, value, err)
}

func (s *Server) report(w http.ResponseWriter, r *http.Request) error {
	value, err := s.audit.Report(r.Context(), r.PathValue("pool"))
	return result(w, 200, value, err)
}

func (s *Server) scrub(w http.ResponseWriter, r *http.Request) error {
	limit, err := wire.Integer(r, "limit", 25, 1, 250)
	if err != nil {
		return err
	}
	value, err := s.audit.Scrub(r.Context(), r.PathValue("pool"), r.URL.Query().Get("after"), limit)
	return result(w, 200, value, err)
}

func (s *Server) reserve(w http.ResponseWriter, r *http.Request) error {
	var req reservation.Request
	if err := wire.Decode(w, r, &req); err != nil {
		return err
	}
	value, err := s.reservation.Create(r.Context(), req)
	return result(w, 200, value, err)
}

func (s *Server) reservationGet(w http.ResponseWriter, r *http.Request) error {
	value, err := s.reservation.Get(r.Context(), r.PathValue("id"))
	return result(w, 200, value, err)
}

func (s *Server) release(w http.ResponseWriter, r *http.Request) error {
	value, err := s.reservation.Release(r.Context(), r.PathValue("id"))
	return result(w, 200, value, err)
}

func (s *Server) append(w http.ResponseWriter, r *http.Request) error {
	offset, err := wire.Integer(r, "offset", -1, 0, wire.MaxObject)
	if err != nil {
		return err
	}
	data, err := wire.Body(w, r, wire.MaxChunk)
	if err != nil {
		return err
	}
	value, err := s.upload.Append(r.Context(), r.PathValue("id"), offset, data)
	return result(w, 200, value, err)
}

func (s *Server) confirm(w http.ResponseWriter, r *http.Request) error {
	pool := r.URL.Query().Get("pool")
	if pool != "" && !wire.Name(pool) {
		return wire.Bad("invalid pool")
	}
	value, err := s.upload.ConfirmOn(r.Context(), r.PathValue("id"), pool)
	return result(w, 200, value, err)
}

// handoff moves an in-progress upload to the merge target. The body may name
// the merge plan, the destination pool, or both.
func (s *Server) handoff(w http.ResponseWriter, r *http.Request) error {
	var req reservation.HandoffRequest
	if err := wire.Decode(w, r, &req); err != nil {
		return err
	}
	if req.Plan != "" && !wire.Name(req.Plan) {
		return wire.Bad("invalid merge plan")
	}
	if req.Target != "" && !wire.Name(req.Target) {
		return wire.Bad("invalid target pool")
	}
	value, err := s.reservation.Handoff(r.Context(), r.PathValue("id"), req)
	return result(w, 200, value, err)
}

func (s *Server) objects(w http.ResponseWriter, r *http.Request) error {
	limit, err := wire.Integer(r, "limit", 50, 1, 500)
	if err != nil {
		return err
	}
	qs := r.URL.Query()
	value, err := catalog.Objects(r.Context(), s.store.SQL(), qs.Get("pool"), qs.Get("after"), limit)
	return result(w, 200, value, err)
}

func (s *Server) object(w http.ResponseWriter, r *http.Request) error {
	value, err := s.upload.Object(r.Context(), r.PathValue("name"))
	return result(w, 200, value, err)
}

func (s *Server) read(w http.ResponseWriter, r *http.Request) error {
	offset, err := wire.Integer(r, "offset", 0, 0, wire.MaxObject)
	if err != nil {
		return err
	}
	length, err := wire.Integer(r, "limit", wire.MaxObject, 0, wire.MaxObject)
	if err != nil {
		return err
	}
	data, err := s.upload.Read(r.Context(), r.PathValue("name"), offset, length)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(data.Length, 10))
	w.Header().Set("X-Object-Pool", data.Object.Pool)
	w.Header().Set("X-Object-Digest", data.Object.Digest)
	w.Header().Set("X-Object-Generation", strconv.FormatInt(data.Object.Generation, 10))
	// Push a first chunk independently of later node requests so range readers
	// can make progress without waiting for the entire object to be buffered.
	sink := flushWriter{w: w}
	w.WriteHeader(200)
	if err = data.Stream(r.Context(), sink); err != nil {
		slog.Warn("object stream stopped", "object", data.Object.Name, "generation", data.Object.Generation, "error", err)
	}
	return nil
}

type flushWriter struct{ w http.ResponseWriter }

func (f flushWriter) Write(p []byte) (int, error) {
	n, err := f.w.Write(p)
	if err != nil {
		return n, err
	}
	err = http.NewResponseController(f.w).Flush()
	if errors.Is(err, http.ErrNotSupported) {
		err = nil
	}
	return n, err
}

func (s *Server) delete(w http.ResponseWriter, r *http.Request) error {
	generation, err := wire.Integer(r, "generation", -1, 1, 1<<62)
	if err != nil {
		return err
	}
	value, err := s.upload.Delete(r.Context(), r.PathValue("name"), generation)
	return result(w, 200, value, err)
}

func (s *Server) mergeStart(w http.ResponseWriter, r *http.Request) error {
	var req mover.StartRequest
	if err := wire.Decode(w, r, &req); err != nil {
		return err
	}
	value, err := s.move.Start(r.Context(), req)
	return result(w, 200, value, err)
}

func (s *Server) merge(w http.ResponseWriter, r *http.Request) error {
	value, err := catalog.GetPlan(r.Context(), s.store.SQL(), r.PathValue("id"))
	return result(w, 200, value, err)
}

func (s *Server) items(w http.ResponseWriter, r *http.Request) error {
	limit, err := wire.Integer(r, "limit", 50, 1, 500)
	if err != nil {
		return err
	}
	id := r.PathValue("id")
	if _, err = catalog.GetPlan(r.Context(), s.store.SQL(), id); err != nil {
		return err
	}
	value, err := catalog.PlanItems(r.Context(), s.store.SQL(), id, r.URL.Query().Get("after"), limit)
	return result(w, 200, value, err)
}

func (s *Server) advance(w http.ResponseWriter, r *http.Request) error {
	value, err := s.move.Advance(r.Context(), r.PathValue("id"))
	return result(w, 200, value, err)
}

// handoffUploads moves every open upload staged on a merge's source pool to its
// target. A destination that cannot fit an upload leaves that upload on the
// source, so the original client can keep writing; nothing is released early.
func (s *Server) handoffUploads(w http.ResponseWriter, r *http.Request) error {
	value, err := s.move.HandoffSourceUploads(r.Context(), r.PathValue("id"))
	return result(w, 200, value, err)
}

func (s *Server) reservationSweep(w http.ResponseWriter, r *http.Request) error {
	limit, err := wire.Integer(r, "limit", 25, 1, 250)
	if err != nil {
		return err
	}
	value, err := s.reservation.Sweep(r.Context(), limit)
	return result(w, 200, value, err)
}

func (s *Server) handoffSweep(w http.ResponseWriter, r *http.Request) error {
	limit, err := wire.Integer(r, "limit", 25, 1, 250)
	if err != nil {
		return err
	}
	value, err := s.reservation.ResumeHandoffs(r.Context(), limit)
	return result(w, 200, value, err)
}

func (s *Server) retirementSweep(w http.ResponseWriter, r *http.Request) error {
	limit, err := wire.Integer(r, "limit", 25, 1, 250)
	if err != nil {
		return err
	}
	value, err := s.move.Sweep(r.Context(), limit)
	return result(w, 200, value, err)
}

func (s *Server) events(w http.ResponseWriter, r *http.Request) error {
	after, err := wire.Integer(r, "after", 0, 0, 1<<62)
	if err != nil {
		return err
	}
	limit, err := wire.Integer(r, "limit", 50, 1, 500)
	if err != nil {
		return err
	}
	value, err := catalog.Events(r.Context(), s.store.SQL(), after, limit, r.URL.Query().Get("subject"))
	return result(w, 200, value, err)
}
