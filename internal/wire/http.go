package wire

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	MaxChunk  = 1 << 20
	MaxObject = 1 << 30
)

type Fault struct {
	Status  int    `json:"-"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *Fault) Error() string { return e.Code + ": " + e.Message }

func Err(status int, code, message string) error {
	return &Fault{status, code, message}
}

func Is(err error, code string) bool {
	var f *Fault
	return errors.As(err, &f) && f.Code == code
}

func Bad(message string) error         { return Err(400, "invalid", message) }
func Missing(message string) error     { return Err(404, "missing", message) }
func Conflict(message string) error    { return Err(409, "conflict", message) }
func Unavailable(message string) error { return Err(503, "unavailable", message) }
func Full(message string) error        { return Err(507, "no_space", message) }

var namePattern = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,95}$")

func Name(s string) bool { return namePattern.MatchString(s) }

func Token() string {
	var b [16]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func JSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		slog.Debug("response closed", "error", err)
	}
}

func Decode(w http.ResponseWriter, r *http.Request, value any) error {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	d.DisallowUnknownFields()
	if err := d.Decode(value); err != nil {
		return Bad("invalid JSON: " + err.Error())
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return Bad("expected one JSON value")
	}
	return nil
}

func Error(w http.ResponseWriter, err error) {
	var e *Fault
	switch {
	case errors.As(err, &e):
	case errors.Is(err, context.Canceled):
		e = &Fault{408, "canceled", "request canceled"}
	case errors.Is(err, context.DeadlineExceeded):
		e = &Fault{504, "deadline", "operation deadline exceeded"}
	default:
		slog.Error("request failed", "error", err)
		e = &Fault{500, "internal", "operation could not be recorded"}
	}
	JSON(w, e.Status, e)
}

type Handler func(http.ResponseWriter, *http.Request) error

func Handle(m *http.ServeMux, pattern string, handler Handler) {
	m.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		if err := handler(w, r); err != nil {
			Error(w, err)
		}
	})
}

func Body(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, error) {
	value, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return nil, Err(413, "too_large", "request exceeds the allowed chunk size")
		}
		return nil, err
	}
	return value, nil
}

func Integer(r *http.Request, key string, fallback, min, max int64) (int64, error) {
	raw := r.URL.Query().Get(key)
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value < min || value > max {
		return 0, Bad("invalid " + key)
	}
	return value, nil
}

func HTTPError(resp *http.Response) error {
	var e Fault
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&e); err != nil || e.Code == "" {
		return Unavailable(fmt.Sprintf("node returned HTTP %d", resp.StatusCode))
	}
	e.Status = resp.StatusCode
	return &e
}

func Endpoint(address string) (*url.URL, error) {
	parsed, err := url.Parse(address)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") ||
		parsed.User != nil || parsed.Fragment != "" || parsed.RawQuery != "" ||
		strings.Trim(parsed.Path, "/") != "" {
		return nil, fmt.Errorf("invalid node URL")
	}
	return parsed, nil
}

func Server(address string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr: address, Handler: handler, ReadHeaderTimeout: 4 * time.Second,
		ReadTimeout: 25 * time.Second, WriteTimeout: 45 * time.Second,
		IdleTimeout: 45 * time.Second, MaxHeaderBytes: 32 << 10,
	}
}
