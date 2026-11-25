package agent

import (
	"net/http"
	"slices"
	"strconv"
	"time"

	"poolballast/internal/wire"
)

type PiecePage struct {
	Pool     string  `json:"pool"`
	Revision uint64  `json:"revision"`
	After    string  `json:"after"`
	Next     string  `json:"next,omitempty"`
	Pieces   []Piece `json:"pieces"`
}

type ReleasePage struct {
	Pool     string    `json:"pool"`
	Revision uint64    `json:"revision"`
	After    string    `json:"after"`
	Next     string    `json:"next,omitempty"`
	Releases []Release `json:"releases"`
}

type Geometry struct {
	Pool           string    `json:"pool"`
	Format         int       `json:"format"`
	Revision       uint64    `json:"revision"`
	BlockSize      int64     `json:"block_size"`
	CapacityBlocks int64     `json:"capacity_blocks"`
	IndexedPieces  int       `json:"indexed_pieces"`
	ReleasedPieces int       `json:"released_pieces"`
	CapacityBytes  int64     `json:"capacity_bytes"`
	FileBytes      int64     `json:"file_bytes"`
	FileModifiedAt time.Time `json:"file_modified_at"`
}

func (a *Arena) Geometry() (Geometry, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if err := a.status(); err != nil {
		return Geometry{}, err
	}
	stat, err := a.file.Stat()
	if err != nil {
		return Geometry{}, err
	}
	return Geometry{
		Pool: a.state.Pool, Format: a.state.Version, Revision: a.state.Revision, BlockSize: a.state.BlockSize,
		CapacityBlocks: a.state.CapacityBlocks, IndexedPieces: len(a.state.Pieces), ReleasedPieces: len(a.state.Released),
		CapacityBytes: a.state.BlockSize * a.state.CapacityBlocks, FileBytes: stat.Size(), FileModifiedAt: stat.ModTime().UTC(),
	}, nil
}

type ScanArgs struct {
	After    string
	Limit    int
	Revision uint64
}

func (a *Arena) checkPage(args ScanArgs) error {
	if err := a.status(); err != nil {
		return err
	}
	if args.Revision != 0 && args.Revision != a.state.Revision {
		return wire.Conflict("physical index changed; begin again with its latest revision")
	}
	if args.Limit < 1 || args.Limit > 2048 || (args.After != "" && !wire.Name(args.After)) {
		return wire.Bad("invalid physical index cursor")
	}
	return nil
}

func walkKeys[T any](entries map[string]T, args ScanArgs, match func(T) bool) ([]T, string) {
	keys := make([]string, 0, len(entries))
	for key, row := range entries {
		if key > args.After && match(row) {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	next := ""
	if len(keys) > args.Limit {
		next = keys[args.Limit-1]
		keys = keys[:args.Limit]
	}
	result := make([]T, 0, len(keys))
	for _, key := range keys {
		result = append(result, entries[key])
	}
	return result, next
}

func (a *Arena) Pieces(args ScanArgs, state string) (PiecePage, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if err := a.checkPage(args); err != nil {
		return PiecePage{}, err
	}
	if state != "" && state != "staged" && state != "sealed" {
		return PiecePage{}, wire.Bad("invalid piece state")
	}
	page := PiecePage{Pool: a.state.Pool, Revision: a.state.Revision, After: args.After}
	page.Pieces, page.Next = walkKeys(a.state.Pieces, args, func(p Piece) bool {
		return state == "" || ((state == "sealed") == p.Sealed())
	})
	return page, nil
}

func (a *Arena) Releases(args ScanArgs) (ReleasePage, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if err := a.checkPage(args); err != nil {
		return ReleasePage{}, err
	}
	page := ReleasePage{Pool: a.state.Pool, Revision: a.state.Revision, After: args.After}
	page.Releases, page.Next = walkKeys(a.state.Released, args, func(Release) bool { return true })
	return page, nil
}

func (a *Arena) Released(token string) (Release, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if err := a.status(); err != nil {
		return Release{}, err
	}
	result, ok := a.state.Released[token]
	if !ok {
		return result, wire.Missing("no physical release recorded")
	}
	return result, nil
}

func scanArgs(r *http.Request) (ScanArgs, error) {
	limit, err := wire.Integer(r, "limit", 100, 1, 2048)
	if err != nil {
		return ScanArgs{}, err
	}
	q := r.URL.Query()
	var revision uint64
	if value := q.Get("revision"); value != "" {
		revision, err = strconv.ParseUint(value, 10, 64)
		if err != nil || revision == 0 {
			return ScanArgs{}, wire.Bad("invalid physical revision")
		}
	}
	return ScanArgs{After: q.Get("after"), Limit: int(limit), Revision: revision}, nil
}

func (a *Arena) handleViews(m *http.ServeMux) {
	wire.Handle(m, "GET /v1/geometry", func(w http.ResponseWriter, r *http.Request) error {
		value, err := a.Geometry()
		if err == nil {
			wire.JSON(w, 200, value)
		}
		return err
	})
	wire.Handle(m, "GET /v1/pieces", func(w http.ResponseWriter, r *http.Request) error {
		args, err := scanArgs(r)
		if err != nil {
			return err
		}
		value, err := a.Pieces(args, r.URL.Query().Get("state"))
		if err == nil {
			wire.JSON(w, 200, value)
		}
		return err
	})
	wire.Handle(m, "GET /v1/releases", func(w http.ResponseWriter, r *http.Request) error {
		args, err := scanArgs(r)
		if err != nil {
			return err
		}
		value, err := a.Releases(args)
		if err == nil {
			wire.JSON(w, 200, value)
		}
		return err
	})
	wire.Handle(m, "GET /v1/releases/{token}", func(w http.ResponseWriter, r *http.Request) error {
		value, err := a.Released(r.PathValue("token"))
		if err == nil {
			wire.JSON(w, 200, value)
		}
		return err
	})
}
