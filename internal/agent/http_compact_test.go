package agent

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// putPiece drives the real agent HTTP API: reserve, write, seal.
func putPiece(t *testing.T, h http.Handler, token string, body []byte, budget int64) {
	t.Helper()
	raw, _ := json.Marshal(reserveRequest{Size: int64(len(body)), MoveBudgetBytes: budget})
	resp := httptest.NewRecorder()
	h.ServeHTTP(resp, httptest.NewRequest(http.MethodPut, "/v1/pieces/"+token, bytes.NewReader(raw)))
	if resp.Code != http.StatusOK {
		t.Fatalf("reserve %s: %d %s", token, resp.Code, resp.Body.String())
	}
	var receipt ReserveReceipt
	if err := json.Unmarshal(resp.Body.Bytes(), &receipt); err != nil {
		t.Fatal(err)
	}
	if receipt.Token != token || receipt.Size != int64(len(body)) {
		t.Fatalf("bad reserve receipt: %+v", receipt)
	}
	// Write the body in chunks no larger than the API limit.
	for off := 0; off < len(body); {
		n := min(len(body)-off, MaxChunkForTest)
		req := httptest.NewRequest(http.MethodPatch,
			"/v1/pieces/"+token+"?offset="+itoa(off), bytes.NewReader(body[off:off+n]))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("write %s: %d %s", token, rec.Code, rec.Body.String())
		}
		off += n
	}
	sealReq := httptest.NewRequest(http.MethodPost, "/v1/pieces/"+token+"/seal", nil)
	sealRec := httptest.NewRecorder()
	h.ServeHTTP(sealRec, sealReq)
	if sealRec.Code != http.StatusOK {
		t.Fatalf("seal %s: %d %s", token, sealRec.Code, sealRec.Body.String())
	}
}

const MaxChunkForTest = 1 << 20

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

// TestHTTPCompactionRoundTrip exercises compaction through the real agent HTTP
// surface, including the move budget, byte identity and post-reopen reads.
func TestHTTPCompactionRoundTrip(t *testing.T) {
	a, err := Open(t.TempDir(), "north", 6*4096, 4096)
	if err != nil {
		t.Fatal(err)
	}
	h := a.Handler()
	// S H S H S H: fill all six, then release three alternating slots.
	for _, token := range []string{"a", "h1", "b", "h2", "c", "h3"} {
		raw, _ := json.Marshal(reserveRequest{Size: 4096})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/v1/pieces/"+token, bytes.NewReader(raw)))
		if rec.Code != http.StatusOK {
			t.Fatalf("setup reserve %s: %s", token, rec.Body.String())
		}
	}
	for _, token := range []string{"a", "b", "c"} {
		putPiece(t, h, token, bytes.Repeat([]byte{token[0]}, 4096), 0)
	}
	for _, token := range []string{"h1", "h2", "h3"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, "/v1/pieces/"+token, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("release %s: %s", token, rec.Body.String())
		}
	}

	// Under-budget request is rejected with 507 and leaves the layout intact.
	raw, _ := json.Marshal(reserveRequest{Size: 2 * 4096, MoveBudgetBytes: 8191})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/v1/pieces/big", bytes.NewReader(raw)))
	if rec.Code != http.StatusInsufficientStorage {
		t.Fatalf("expected 507, got %d %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "no_space") {
		t.Fatalf("expected no_space fault, got %s", rec.Body.String())
	}

	// A sufficient budget compacts and grants a writable two-block extent.
	raw, _ = json.Marshal(reserveRequest{Size: 2 * 4096, MoveBudgetBytes: 8192})
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/v1/pieces/big", bytes.NewReader(raw)))
	if rec.Code != http.StatusOK {
		t.Fatalf("compacting reserve: %d %s", rec.Code, rec.Body.String())
	}
	var granted ReserveReceipt
	if err = json.Unmarshal(rec.Body.Bytes(), &granted); err != nil {
		t.Fatal(err)
	}
	if granted.Blocks != 2 || granted.MovedBytes != 8192 || len(granted.MovedTokens) != 2 {
		t.Fatalf("unexpected grant: %+v", granted)
	}

	// The new extent accepts an upload end to end and then seals.
	payload := bytes.Repeat([]byte{'z'}, 2*4096)
	putPiece(t, h, "big", payload, 0)

	// Every relocated sealed object still serves its original bytes.
	for _, token := range []string{"a", "b", "c"} {
		req := httptest.NewRequest(http.MethodGet, "/v1/pieces/"+token+"/bytes?offset=0&limit=4096", nil)
		r := httptest.NewRecorder()
		h.ServeHTTP(r, req)
		if r.Code != http.StatusOK || !bytes.Equal(r.Body.Bytes(), bytes.Repeat([]byte{token[0]}, 4096)) {
			t.Fatalf("bytes for %s changed after HTTP compaction: %d", token, r.Code)
		}
	}

	// Reopen the arena and confirm the moved generations still read fully.
	root := a.root
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(root, "north", 6*4096, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	rh := reopened.Handler()
	for _, token := range []string{"a", "b", "c"} {
		req := httptest.NewRequest(http.MethodGet, "/v1/pieces/"+token+"/bytes?offset=0&limit=4096", nil)
		r := httptest.NewRecorder()
		rh.ServeHTTP(r, req)
		if r.Code != http.StatusOK || !bytes.Equal(r.Body.Bytes(), bytes.Repeat([]byte{token[0]}, 4096)) {
			t.Fatalf("post-reopen bytes for %s wrong: %d", token, r.Code)
		}
	}
}
