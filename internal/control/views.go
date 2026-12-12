package control

import (
	"net/http"

	"poolballast/internal/catalog"
	"poolballast/internal/reservation"
	"poolballast/internal/wire"
)

func (s *Server) quote(w http.ResponseWriter, r *http.Request) error {
	var input reservation.QuoteRequest
	if err := wire.Decode(w, r, &input); err != nil {
		return err
	}
	value, err := s.reservation.Quote(r.Context(), input)
	return result(w, 200, value, err)
}

func (s *Server) activity(w http.ResponseWriter, r *http.Request) error {
	value, err := s.store.Activity(r.Context(), r.PathValue("pool"))
	return result(w, 200, value, err)
}

func (s *Server) plans(w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	state := q.Get("state")
	if state != "" && state != "running" && state != "complete" {
		return wire.Bad("invalid merge plan state")
	}
	limit, err := wire.Integer(r, "limit", 50, 1, 500)
	if err != nil {
		return err
	}
	value, err := catalog.Plans(r.Context(), s.store.SQL(), state, q.Get("after"), limit)
	return result(w, 200, value, err)
}

func (s *Server) mergeOverview(w http.ResponseWriter, r *http.Request) error {
	limit, err := wire.Integer(r, "failures", 10, 1, 100)
	if err != nil {
		return err
	}
	value, err := s.store.PlanOverview(r.Context(), r.PathValue("id"), limit)
	return result(w, 200, value, err)
}

func (s *Server) retirementPage(w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	state := q.Get("state")
	if state != "" && state != "pending" && state != "released" {
		return wire.Bad("invalid retirement state")
	}
	limit, err := wire.Integer(r, "limit", 50, 1, 500)
	if err != nil {
		return err
	}
	value, err := catalog.Retirements(r.Context(), s.store.SQL(), q.Get("pool"), state, q.Get("after"), limit)
	return result(w, 200, value, err)
}

func (s *Server) retirement(w http.ResponseWriter, r *http.Request) error {
	value, err := catalog.GetRetirement(r.Context(), s.store.SQL(), r.PathValue("token"))
	return result(w, 200, value, err)
}

func (s *Server) histories(w http.ResponseWriter, r *http.Request) error {
	name := r.URL.Query().Get("name")
	if name != "" && !wire.Name(name) {
		return wire.Bad("invalid object name")
	}
	state := r.URL.Query().Get("state")
	if state != "" && state != "retained" && state != "reclaimed" {
		return wire.Bad("invalid history state")
	}
	limit, err := wire.Integer(r, "limit", 200, 1, 500)
	if err != nil {
		return err
	}
	value, err := s.store.History(r.Context(), name, state, r.URL.Query().Get("after"), limit)
	return result(w, 200, value, err)
}
