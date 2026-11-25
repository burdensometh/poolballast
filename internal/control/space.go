package control

import (
	"net/http"

	"poolballast/internal/audit"
	"poolballast/internal/reservation"
	"poolballast/internal/wire"
)

func (s *Server) space(w http.ResponseWriter, r *http.Request) error {
	sizes, err := audit.Sizes(r.URL.Query()["size"])
	if err != nil {
		return err
	}
	windows, err := wire.Integer(r, "windows", 0, 0, 32)
	if err != nil {
		return err
	}
	value, err := s.audit.Space(r.Context(), r.PathValue("pool"), sizes, int(windows))
	return result(w, 200, value, err)
}

func (s *Server) reservationQueue(w http.ResponseWriter, r *http.Request) error {
	limit, err := wire.Integer(r, "limit", 50, 1, 250)
	if err != nil {
		return err
	}
	q := r.URL.Query()
	before, err := reservation.Before(q.Get("before"))
	if err != nil {
		return err
	}
	filter := reservation.QueueArgs{
		Pool: q.Get("pool"), Status: q.Get("status"), Before: before, After: q.Get("after"), Limit: limit,
	}
	value, err := s.reservation.Queue(r.Context(), filter)
	return result(w, 200, value, err)
}
