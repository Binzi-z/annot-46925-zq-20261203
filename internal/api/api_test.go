package api_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	pilot "example.com/service-pilot/s06"
	"example.com/service-pilot/s06/internal/api"
)

// call invokes the full HTTP handler stack in-process (routing, JSON
// encoding, error mapping) without opening a socket, so the test suite is
// usable in sandboxed environments where loopback listen is forbidden.
func call(t *testing.T, h http.Handler, method, path string, body any) (int, map[string]any) {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		rdr = bytes.NewReader(b)
	}
	req := httptest.NewRequest(method, path, rdr)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func callRaw(t *testing.T, h http.Handler, method, path, raw string) (int, pilot.State) {
	t.Helper()
	req := httptest.NewRequest(method, path, bytes.NewBufferString(raw))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var st pilot.State
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
		t.Fatalf("decode state: %v body=%s", err, rec.Body.String())
	}
	return rec.Code, st
}

func TestHTTPEndToEnd(t *testing.T) {
	h := api.New(pilot.NewEngine()).Handler()

	// health
	if code, _ := call(t, h, "GET", "/healthz", nil); code != 200 {
		t.Fatalf("healthz status=%d", code)
	}

	// Reset from the shipped synthetic sample (fall back to embedded shape).
	raw, err := os.ReadFile("../../task/sample.json")
	if err != nil {
		raw = []byte(`{"capacity":{"b":1,"a":1},"orders":[
			{"compatible":["a","b"],"id":"flexible","units":1},
			{"compatible":["a"],"id":"fixed","units":1}]}`)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	code, resp := call(t, h, "POST", "/v1/reset", doc)
	if code != 200 {
		t.Fatalf("reset status=%d body=%v", code, resp)
	}
	state, ok := resp["state"].(map[string]any)
	if !ok {
		t.Fatalf("reset response missing state: %v", resp)
	}
	scores := state["scores"].(map[string]any)
	if scores["normalFulfilled"].(float64) != 2 {
		t.Fatalf("sample scores = %v", scores)
	}
	batch := resp["batch"].(map[string]any)
	if batch["batchId"] != "B0001" {
		t.Fatalf("load batch id = %v", batch["batchId"])
	}

	// GET state
	code, stResp := call(t, h, "GET", "/v1/state", nil)
	if code != 200 || stResp["version"].(float64) != 1 {
		t.Fatalf("state code=%d resp version=%v", code, stResp["version"])
	}

	// Dedicated chain scenario via reset.
	chainDoc := map[string]any{
		"capacity": map[string]int{"s1": 1, "s2": 1, "s3": 1},
		"orders": []map[string]any{
			{"id": "old1", "units": 1, "compatible": []string{"s1", "s2"}},
			{"id": "old2", "units": 1, "compatible": []string{"s2", "s3"}},
		},
	}
	if code, resp := call(t, h, "POST", "/v1/reset", chainDoc); code != 200 {
		t.Fatalf("chain reset code=%d %v", code, resp)
	}
	arrive := map[string]any{
		"batchId": "arrive-new1",
		"ops": []any{map[string]any{
			"type":  "upsert_order",
			"order": map[string]any{"id": "new1", "units": 1, "compatible": []string{"s1"}},
		}},
	}
	code, resp = call(t, h, "POST", "/v1/batches", arrive)
	if code != 200 {
		t.Fatalf("batch code=%d resp=%v", code, resp)
	}
	br := resp["batch"].(map[string]any)
	if int(br["groupsTraversed"].(float64)) != 1 || int(br["groupsReallocated"].(float64)) != 1 {
		t.Fatalf("group report = traversed %v realloc %v", br["groupsTraversed"], br["groupsReallocated"])
	}
	st := resp["state"].(map[string]any)
	lines := st["lines"].([]any)
	got := map[[2]string]int{}
	for _, l := range lines {
		m := l.(map[string]any)
		got[[2]string{m["orderId"].(string), m["slotId"].(string)}] = int(m["temporaryUnits"].(float64))
	}
	for k, v := range map[[2]string]int{
		{"new1", "s1"}: 1, {"old1", "s2"}: 1, {"old2", "s3"}: 1,
	} {
		if got[k] != v {
			t.Fatalf("chain edge %v = %d want %d; map=%v", k, got[k], v, got)
		}
	}

	// Invalid batch -> 422 with reasons, state retained.
	bad := map[string]any{
		"batchId": "bad-one",
		"ops": []any{map[string]any{
			"type":  "upsert_order",
			"order": map[string]any{"id": "old1", "units": 0, "compatible": []string{"s1", "s2"}},
		}},
	}
	code, errBody := call(t, h, "POST", "/v1/batches", bad)
	if code != http.StatusUnprocessableEntity {
		t.Fatalf("invalid batch status=%d want 422 body=%v", code, errBody)
	}
	if _, ok := errBody["reasons"]; !ok {
		t.Fatalf("422 body missing reasons: %v", errBody)
	}
	code, stAfter := call(t, h, "GET", "/v1/state", nil)
	if code != 200 || int(stAfter["version"].(float64)) != 2 { // chain reset v1 + arrive v2; bad rejected
		t.Fatalf("state after rejected batch version=%v code=%d", stAfter["version"], code)
	}

	// Batch history + detail + 404.
	code, list := call(t, h, "GET", "/v1/batches", nil)
	if code != 200 {
		t.Fatalf("list batches code=%d", code)
	}
	batches := list["batches"].([]any)
	if len(batches) != 2 { // load + arrive; rejected batch not recorded
		t.Fatalf("batch history len=%d want 2", len(batches))
	}
	code, detail := call(t, h, "GET", "/v1/batches/arrive-new1", nil)
	if code != 200 || detail["batchId"] != "arrive-new1" {
		t.Fatalf("batch detail code=%d body=%v", code, detail)
	}
	code, _ = call(t, h, "GET", "/v1/batches/missing", nil)
	if code != http.StatusNotFound {
		t.Fatalf("missing batch status=%d want 404", code)
	}

	// Query filter.
	code, qst := callRaw(t, h, "POST", "/v1/query", `{"orderId":"old1"}`)
	if code != 200 {
		t.Fatalf("query code=%d", code)
	}
	if len(qst.Orders) != 1 || qst.Orders[0].ID != "old1" {
		t.Fatalf("query filter orders=%+v", qst.Orders)
	}
	if len(qst.Lines) != 1 || qst.Lines[0].SlotID != "s2" {
		t.Fatalf("query filter lines=%+v", qst.Lines)
	}

	// Unknown path -> 404 via index handler.
	if code, _ := call(t, h, "GET", "/nope", nil); code != http.StatusNotFound {
		t.Fatalf("unknown path status=%d want 404", code)
	}
}
