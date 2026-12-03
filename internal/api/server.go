// Package api exposes the pilot engine as a local JSON HTTP service.
//
// Endpoints:
//
//	GET  /healthz             liveness probe
//	GET  /                    short API description
//	POST /v1/reset            replace catalog with an InitialDoc (sample shape)
//	PUT  /v1/state            alias of POST /v1/reset
//	POST /v1/batches          apply one atomic BatchRequest
//	POST /v1/query           same snapshot as GET /v1/state (optional filter)
//	GET  /v1/state            full current query snapshot
//	GET  /v1/batches          all committed batch records
//	GET  /v1/batches/{id}    one batch record (changes + group report)
//
// All request/response bodies are JSON. Validation failures return 422 with
// a {"error":"validation_failed","reasons":[...]} body and leave the state
// at the previous version.
package api

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"
	"time"

	"example.com/service-pilot/s06"
)

// Server wires an engine to an http.Handler.
type Server struct {
	Engine *pilot.Engine
}

// New creates an HTTP server backed by eng.
func New(eng *pilot.Engine) *Server {
	return &Server{Engine: eng}
}

// Handler returns the configured mux (useful for httptest).
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /", s.handleIndex)
	mux.HandleFunc("POST /v1/reset", s.handleReset)
	mux.HandleFunc("PUT /v1/state", s.handleReset)
	mux.HandleFunc("POST /v1/batches", s.handleBatch)
	mux.HandleFunc("POST /v1/query", s.handleQuery)
	mux.HandleFunc("GET /v1/state", s.handleState)
	mux.HandleFunc("GET /v1/batches", s.handleBatches)
	mux.HandleFunc("GET /v1/batches/{id}", s.handleBatchDetail)
	return logging(cors(mux))
}

// ListenAndServe serves on addr.
func (s *Server) ListenAndServe(addr string) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	log.Printf("pilot service listening on http://%s", addr)
	return srv.ListenAndServe()
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": "pilot"})
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		writeError(w, http.StatusNotFound, "not_found", "unknown path "+r.URL.Path, nil)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"service": "pilot-allocation",
		"endpoints": []string{
			"GET /healthz",
			"POST /v1/reset",
			"POST /v1/batches",
			"GET /v1/state",
			"POST /v1/query",
			"GET /v1/batches",
			"GET /v1/batches/{id}",
		},
		"objective": []string{
			"maximize high-priority fulfilled units",
			"maximize normal-priority fulfilled units",
			"minimize total transfer cost",
			"stable tie-break by input business-ID order",
		},
	})
}

func (s *Server) handleReset(w http.ResponseWriter, r *http.Request) {
	var doc pilot.InitialDoc
	if err := decodeJSON(r, &doc); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), nil)
		return
	}
	rec, err := s.Engine.Reset(doc)
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, pilot.BatchResponse{Batch: *rec, State: s.Engine.State()})
}

func (s *Server) handleBatch(w http.ResponseWriter, r *http.Request) {
	var req pilot.BatchRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error(), nil)
		return
	}
	rec, err := s.Engine.Apply(req)
	if err != nil {
		s.writeEngineError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, pilot.BatchResponse{Batch: *rec, State: s.Engine.State()})
}

func (s *Server) handleState(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.Engine.State())
}

func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	var q struct {
		OrderID string `json:"orderId"`
	}
	_ = json.NewDecoder(r.Body).Decode(&q)
	st := s.Engine.State()
	if q.OrderID != "" {
		orders := []pilot.OrderStatus{}
		for _, o := range st.Orders {
			if o.ID == q.OrderID {
				orders = append(orders, o)
			}
		}
		allocs := []pilot.AllocationItem{}
		lines := []pilot.AllocationLine{}
		for _, a := range st.Allocations {
			if a.OrderID == q.OrderID {
				allocs = append(allocs, a)
			}
		}
		for _, l := range st.Lines {
			if l.OrderID == q.OrderID {
				lines = append(lines, l)
			}
		}
		st.Orders = orders
		st.Allocations = allocs
		st.Lines = lines
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleBatches(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"batches": s.Engine.Batches()})
}

func (s *Server) handleBatchDetail(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	rec, ok := s.Engine.Batch(id)
	if !ok {
		writeError(w, http.StatusNotFound, "batch_not_found", "no batch with id "+id, nil)
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

func (s *Server) writeEngineError(w http.ResponseWriter, err error) {
	var ve *pilot.ValidationError
	if errors.As(err, &ve) {
		writeError(w, http.StatusUnprocessableEntity, "validation_failed",
			"batch rejected; previous version retained", ve.Reasons)
		return
	}
	var ce *pilot.ConflictError
	if errors.As(err, &ce) {
		writeError(w, http.StatusConflict, "batch_conflict", ce.Error(), nil)
		return
	}
	writeError(w, http.StatusInternalServerError, "internal", err.Error(), nil)
}

// ---- helpers ----

func decodeJSON(r *http.Request, dst any) error {
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		return err
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, message string, reasons []string) {
	body := map[string]any{"error": code, "message": message}
	if len(reasons) > 0 {
		body["reasons"] = reasons
	}
	writeJSON(w, status, body)
}

func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func logging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, r)
		if strings.HasPrefix(r.URL.Path, "/healthz") {
			return
		}
		log.Printf("%s %s -> %d (%s)", r.Method, r.URL.Path, sw.status, time.Since(start).Round(time.Millisecond))
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}
