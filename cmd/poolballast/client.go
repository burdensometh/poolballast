package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"poolballast/internal/reservation"
	"poolballast/internal/wire"
)

type apiClient struct {
	base string
	http *http.Client
}

func newAPI(raw string) (apiClient, error) {
	base, err := wire.Endpoint(raw)
	if err != nil {
		return apiClient{}, err
	}
	return apiClient{base: strings.TrimSuffix(base.String(), "/"), http: &http.Client{Timeout: 45 * time.Second}}, nil
}

func (c apiClient) do(ctx context.Context, method, path, kind string, body io.Reader) (*http.Response, error) {
	if !strings.HasPrefix(path, "/v1/") && path != "/health" {
		return nil, fmt.Errorf("specify a local API path")
	}
	call, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return nil, err
	}
	if kind != "" {
		call.Header.Set("Content-Type", kind)
	}
	response, err := c.http.Do(call)
	if err != nil {
		return nil, err
	}
	if response.StatusCode >= 400 {
		defer response.Body.Close()
		return nil, fmt.Errorf("HTTP %d: %w", response.StatusCode, wire.HTTPError(response))
	}
	return response, nil
}

func request(ctx context.Context, args []string) error {
	cfg := flags("request")
	address := cfg.String("url", env("BALLAST_URL", "http://127.0.0.1:8100"), "control URL")
	method := cfg.String("method", "GET", "HTTP method")
	jsonBody := cfg.String("json", "", "inline JSON request")
	file := cfg.String("file", "", "request body file, or - for stdin")
	kind := cfg.String("content-type", "application/octet-stream", "content type of --file")
	if err := cfg.Parse(args); err != nil {
		return err
	}
	if cfg.NArg() != 1 || (*jsonBody != "" && *file != "") {
		return fmt.Errorf("request takes one path and at most one body")
	}
	client, err := newAPI(*address)
	if err != nil {
		return err
	}
	var body io.Reader
	switch {
	case *jsonBody != "":
		body = strings.NewReader(*jsonBody)
		*kind = "application/json"
	case *file == "-":
		body = os.Stdin
	case *file != "":
		handle, err := os.Open(*file)
		if err != nil {
			return err
		}
		defer handle.Close()
		body = handle
	}
	response, err := client.do(ctx, *method, cfg.Arg(0), *kind, body)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	_, err = io.Copy(os.Stdout, response.Body)
	return err
}

func uploadFile(ctx context.Context, args []string) error {
	cfg := flags("put")
	address := cfg.String("url", env("BALLAST_URL", "http://127.0.0.1:8100"), "control URL")
	pool := cfg.String("pool", "north", "destination pool")
	name := cfg.String("name", "", "object name")
	id := cfg.String("id", "", "stable reservation request ID")
	ttl := cfg.Int64("ttl", 300, "reservation length in seconds")
	generation := cfg.Int64("generation", 0, "expected object generation, or zero for create")
	moveBudget := cfg.Int64("move-budget", 0, "max logical bytes the node may relocate to make room")
	if err := cfg.Parse(args); err != nil {
		return err
	}
	if cfg.NArg() != 1 || !wire.Name(*name) || !wire.Name(*id) || !wire.Name(*pool) {
		return fmt.Errorf("put requires -name, -id and one regular file")
	}
	f, err := os.Open(cfg.Arg(0))
	if err != nil {
		return err
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		return err
	}
	if !stat.Mode().IsRegular() {
		return fmt.Errorf("put accepts a regular file")
	}
	client, err := newAPI(*address)
	if err != nil {
		return err
	}
	return client.upload(ctx, f, reservation.Request{
		ID: *id, Object: *name, Pool: *pool, Size: stat.Size(), TTLSeconds: *ttl,
		ExpectedGeneration: *generation, MoveBudgetBytes: *moveBudget,
	})
}

func (c apiClient) upload(ctx context.Context, f *os.File, input reservation.Request) error {
	data, err := json.Marshal(input)
	if err != nil {
		return err
	}
	resp, err := c.do(ctx, "POST", "/v1/reservations", "application/json", bytes.NewReader(data))
	if err != nil {
		return err
	}
	var view reservation.View
	err = json.NewDecoder(resp.Body).Decode(&view)
	resp.Body.Close()
	if err != nil {
		return err
	}
	path := "/v1/reservations/" + input.ID
	if view.Status == "delivered" {
		return json.NewEncoder(os.Stdout).Encode(view.Reservation)
	}
	if view.Status != "open" || view.Physical == nil {
		return fmt.Errorf("reservation is %s: %s", view.Status, view.NodeError)
	}
	offset := view.Physical.Written
	if offset < 0 || offset > input.Size {
		return fmt.Errorf("unexpected cursor %d", offset)
	}
	if _, err = f.Seek(offset, io.SeekStart); err != nil {
		return err
	}
	buffer := make([]byte, wire.MaxChunk)
	for offset < input.Size {
		length := min(int64(len(buffer)), input.Size-offset)
		n, err := io.ReadFull(f, buffer[:length])
		if err != nil {
			return err
		}
		part := fmt.Sprintf("%s/chunks?offset=%d", path, offset)
		resp, err = c.do(ctx, "PUT", part, "application/octet-stream", bytes.NewReader(buffer[:n]))
		if err != nil {
			return err
		}
		_, err = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if err != nil {
			return err
		}
		offset += int64(n)
	}
	resp, err = c.do(ctx, "POST", path+"/confirm", "", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, err = io.Copy(os.Stdout, resp.Body)
	return err
}
