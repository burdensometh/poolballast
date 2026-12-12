package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"poolballast/internal/wire"
)

type reserveRequest struct {
	Size int64 `json:"size"`
}

type VerifyResult struct {
	Token    string `json:"token"`
	Digest   string `json:"digest"`
	Expected string `json:"expected"`
	Matched  bool   `json:"matched"`
}

func (a *Arena) Handler() http.Handler {
	mux := http.NewServeMux()
	a.handleViews(mux)
	wire.Handle(mux, "GET /health", func(w http.ResponseWriter, r *http.Request) error {
		a.mu.RLock()
		defer a.mu.RUnlock()
		if err := a.status(); err != nil {
			return err
		}
		wire.JSON(w, 200, map[string]string{"role": "agent", "pool": a.state.Pool})
		return nil
	})
	wire.Handle(mux, "GET /v1/inventory", func(w http.ResponseWriter, r *http.Request) error {
		result, err := a.Inventory()
		if err == nil {
			wire.JSON(w, 200, result)
		}
		return err
	})
	wire.Handle(mux, "GET /v1/pieces/{token}", func(w http.ResponseWriter, r *http.Request) error {
		result, err := a.Piece(r.PathValue("token"))
		if err == nil {
			wire.JSON(w, 200, result)
		}
		return err
	})
	wire.Handle(mux, "PUT /v1/pieces/{token}", func(w http.ResponseWriter, r *http.Request) error {
		var input reserveRequest
		if err := wire.Decode(w, r, &input); err != nil {
			return err
		}
		result, err := a.Reserve(r.PathValue("token"), input.Size)
		if err == nil {
			wire.JSON(w, 200, result)
		}
		return err
	})
	wire.Handle(mux, "PATCH /v1/pieces/{token}", func(w http.ResponseWriter, r *http.Request) error {
		offset, err := wire.Integer(r, "offset", -1, 0, wire.MaxObject)
		if err != nil {
			return err
		}
		data, err := wire.Body(w, r, wire.MaxChunk)
		if err != nil {
			return err
		}
		result, err := a.Write(r.PathValue("token"), offset, data)
		if err == nil {
			wire.JSON(w, 200, result)
		}
		return err
	})
	wire.Handle(mux, "POST /v1/pieces/{token}/seal", func(w http.ResponseWriter, r *http.Request) error {
		result, err := a.Seal(r.PathValue("token"))
		if err == nil {
			wire.JSON(w, 200, result)
		}
		return err
	})
	wire.Handle(mux, "GET /v1/pieces/{token}/verify", func(w http.ResponseWriter, r *http.Request) error {
		token := r.PathValue("token")
		p, err := a.Piece(token)
		if err != nil {
			return err
		}
		actual, err := a.Verify(token)
		if err == nil {
			wire.JSON(w, 200, VerifyResult{Token: token, Digest: actual, Expected: p.Digest, Matched: actual == p.Digest})
		}
		return err
	})
	wire.Handle(mux, "GET /v1/pieces/{token}/bytes", func(w http.ResponseWriter, r *http.Request) error {
		offset, err := wire.Integer(r, "offset", 0, 0, wire.MaxObject)
		if err != nil {
			return err
		}
		limit, err := wire.Integer(r, "limit", wire.MaxChunk, 0, wire.MaxChunk)
		if err != nil {
			return err
		}
		data, err := a.Read(r.PathValue("token"), offset, limit)
		if err != nil {
			return err
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(200)
		_, _ = w.Write(data)
		return nil
	})
	wire.Handle(mux, "GET /v1/pieces/{token}/prefix", func(w http.ResponseWriter, r *http.Request) error {
		offset, err := wire.Integer(r, "offset", 0, 0, wire.MaxObject)
		if err != nil {
			return err
		}
		limit, err := wire.Integer(r, "limit", wire.MaxChunk, 0, wire.MaxChunk)
		if err != nil {
			return err
		}
		data, err := a.ReadPrefix(r.PathValue("token"), offset, limit)
		if err != nil {
			return err
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(200)
		_, _ = w.Write(data)
		return nil
	})
	wire.Handle(mux, "DELETE /v1/pieces/{token}", func(w http.ResponseWriter, r *http.Request) error {
		result, err := a.Release(r.PathValue("token"))
		if err == nil {
			wire.JSON(w, 200, result)
		}
		return err
	})
	return mux
}

type Client struct {
	base *url.URL
	http *http.Client
}

func NewClient(address string) (*Client, error) {
	base, err := wire.Endpoint(address)
	if err != nil {
		return nil, err
	}
	return &Client{base: base, http: &http.Client{
		Timeout:       12 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (c *Client) send(ctx context.Context, method, path, contentType string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.base.String()+path, body)
	if err != nil {
		return nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, wire.Unavailable("storage node not responding")
	}
	if resp.StatusCode != 200 {
		defer resp.Body.Close()
		return nil, wire.HTTPError(resp)
	}
	return resp, nil
}

func call[T any](ctx context.Context, c *Client, method, path, kind string, body io.Reader) (T, error) {
	var result T
	resp, err := c.send(ctx, method, path, kind, body)
	if err != nil {
		return result, err
	}
	defer resp.Body.Close()
	if err = json.NewDecoder(io.LimitReader(resp.Body, 64<<20)).Decode(&result); err != nil {
		return result, wire.Unavailable("storage node returned an incomplete document")
	}
	return result, nil
}

func piecePath(token string) string { return "/v1/pieces/" + url.PathEscape(token) }

func (c *Client) Reserve(ctx context.Context, token string, size int64) (Piece, error) {
	data, _ := json.Marshal(reserveRequest{Size: size})
	return call[Piece](ctx, c, "PUT", piecePath(token), "application/json", bytes.NewReader(data))
}

func (c *Client) Piece(ctx context.Context, token string) (Piece, error) {
	return call[Piece](ctx, c, "GET", piecePath(token), "", nil)
}

func (c *Client) Inventory(ctx context.Context) (Inventory, error) {
	return call[Inventory](ctx, c, "GET", "/v1/inventory", "", nil)
}

func (c *Client) Geometry(ctx context.Context) (Geometry, error) {
	return call[Geometry](ctx, c, "GET", "/v1/geometry", "", nil)
}

func (c *Client) Released(ctx context.Context, token string) (Release, error) {
	return call[Release](ctx, c, "GET", "/v1/releases/"+url.PathEscape(token), "", nil)
}

func (c *Client) Write(ctx context.Context, token string, offset int64, data []byte) (Piece, error) {
	path := fmt.Sprintf("%s?offset=%d", piecePath(token), offset)
	return call[Piece](ctx, c, "PATCH", path, "application/octet-stream", bytes.NewReader(data))
}

func (c *Client) Seal(ctx context.Context, token string) (Piece, error) {
	return call[Piece](ctx, c, "POST", piecePath(token)+"/seal", "", nil)
}

func (c *Client) Verify(ctx context.Context, token string) (VerifyResult, error) {
	return call[VerifyResult](ctx, c, "GET", piecePath(token)+"/verify", "", nil)
}

func (c *Client) Read(ctx context.Context, token string, offset, limit int64) ([]byte, error) {
	path := fmt.Sprintf("%s/bytes?offset=%d&limit=%d", piecePath(token), offset, limit)
	resp, err := c.send(ctx, "GET", path, "", nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || int64(len(data)) > limit {
		return nil, wire.Unavailable("storage node returned an invalid range")
	}
	return data, nil
}

func (c *Client) ReadPrefix(ctx context.Context, token string, offset, limit int64) ([]byte, error) {
	path := fmt.Sprintf("%s/prefix?offset=%d&limit=%d", piecePath(token), offset, limit)
	resp, err := c.send(ctx, "GET", path, "", nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || int64(len(data)) > limit {
		return nil, wire.Unavailable("storage node returned an invalid prefix range")
	}
	return data, nil
}

func (c *Client) Release(ctx context.Context, token string) (Release, error) {
	return call[Release](ctx, c, "DELETE", piecePath(token), "", nil)
}
