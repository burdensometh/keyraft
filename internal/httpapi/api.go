package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"keyraft/internal/delivery"
	"keyraft/internal/domain"
	"keyraft/internal/migrate"
	"keyraft/internal/registry"
)

const MaxRequest = 2 << 20

type Server struct {
	Registry       registry.Service
	Migration      migrate.Service
	Broker         delivery.Broker
	Log            *slog.Logger
	AdminToken     string
	RequestTimeout time.Duration
}

func (s Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /readyz", s.ready)
	mux.HandleFunc("POST /v1/records", s.write)
	mux.HandleFunc("GET /v1/records", s.current)
	mux.HandleFunc("GET /v1/records/{key}", s.key)
	mux.HandleFunc("GET /v1/records/{key}/history", s.history)
	mux.HandleFunc("GET /v1/receipts/{client}/{request}", s.receipt)
	mux.HandleFunc("POST /v1/views", s.open)
	mux.HandleFunc("GET /v1/views/{id}", s.page)
	mux.HandleFunc("PUT /v1/views/{id}", s.renew)
	mux.HandleFunc("DELETE /v1/views/{id}", s.release)
	mux.HandleFunc("GET /v1/admin/state", s.admin(s.state))
	mux.HandleFunc("GET /v1/admin/routes", s.admin(s.routes))
	mux.HandleFunc("GET /v1/admin/broker", s.admin(s.queue))
	mux.HandleFunc("GET /v1/admin/publication", s.admin(s.publication))
	mux.HandleFunc("GET /v1/admin/locations", s.admin(s.locations))
	mux.HandleFunc("GET /v1/admin/inventory/{site}", s.admin(s.inventory))
	mux.HandleFunc("GET /v1/admin/views/{id}/audit", s.admin(s.audit))
	mux.HandleFunc("POST /v1/admin/views/sweep", s.admin(s.sweep))
	mux.HandleFunc("POST /v1/admin/moves", s.admin(s.start))
	mux.HandleFunc("POST /v1/admin/moves/preview", s.admin(s.preview))
	mux.HandleFunc("GET /v1/admin/moves", s.admin(s.moves))
	mux.HandleFunc("GET /v1/admin/moves/{id}", s.admin(s.move))
	mux.HandleFunc("GET /v1/admin/moves/{id}/readiness", s.admin(s.readiness))
	mux.HandleFunc("POST /v1/admin/moves/{id}/{action}", s.admin(s.act))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), s.RequestTimeout)
		defer cancel()
		w.Header().Set("Cache-Control", "no-store")
		mux.ServeHTTP(w, r.WithContext(ctx))
	})
}

type failure struct {
	Error *domain.Fault `json:"error"`
}

func respond(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(value)
}

func (s Server) result(w http.ResponseWriter, r *http.Request, status int, value any, err error) {
	if err == nil {
		respond(w, status, value)
		return
	}
	var fault *domain.Fault
	if !errors.As(err, &fault) {
		if errors.Is(err, context.DeadlineExceeded) {
			fault = domain.NewFault("timeout", "operation timed out")
		} else {
			fault = domain.NewFault("internal", "operation failed")
		}
		s.Log.Error("unexpected operation failure", "method", r.Method, "path", r.URL.Path, "error", err)
	} else if fault.Cause != nil {
		s.Log.Warn("operation dependency unavailable", "code", fault.Code, "error", fault.Cause)
	}
	switch fault.Code {
	case "invalid":
		status = http.StatusBadRequest
	case "unauthorized":
		status = http.StatusUnauthorized
	case "not_found":
		status = http.StatusNotFound
	case "view_gone":
		status = http.StatusGone
	case "revision_conflict", "request_conflict", "route_conflict", "migration_active", "phase_conflict", "copy_mismatch":
		status = http.StatusConflict
	case "sequence_pending", "projection_unavailable":
		status = http.StatusServiceUnavailable
		w.Header().Set("Retry-After", "1")
	case "timeout":
		status = http.StatusGatewayTimeout
	default:
		status = http.StatusInternalServerError
	}
	respond(w, status, failure{Error: fault})
}

func decode(w http.ResponseWriter, r *http.Request, out any) error {
	body := http.MaxBytesReader(w, r.Body, MaxRequest)
	defer body.Close()
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		return domain.NewFault("invalid", "request requires a bounded JSON object: "+err.Error())
	}
	var trailing json.RawMessage
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return domain.NewFault("invalid", "request must contain one JSON object")
	}
	return nil
}

func number(r *http.Request, name string, fallback int64) (int64, error) {
	values, ok := r.URL.Query()[name]
	if !ok {
		return fallback, nil
	}
	if len(values) != 1 {
		return 0, domain.NewFault("invalid", fmt.Sprintf("duplicate %s parameter", name))
	}
	return integer(name, values[0])
}

func integer(name, value string) (int64, error) {
	x, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, domain.NewFault("invalid", fmt.Sprintf("invalid %s", name))
	}
	return x, nil
}

func bounded(r *http.Request, name string, initial, ceiling int) (int, error) {
	size, err := number(r, name, int64(initial))
	if err != nil {
		return 0, err
	}
	if size < 1 || size > int64(ceiling) {
		return 0, domain.NewFault("invalid", fmt.Sprintf("%s outside supported range", name))
	}
	return int(size), nil
}

func interval(r *http.Request) (domain.Span, error) {
	start, err := number(r, "start", domain.MinKey)
	if err != nil {
		return domain.Span{}, err
	}
	end, err := number(r, "end", domain.MaxKey)
	if err != nil {
		return domain.Span{}, err
	}
	s := domain.Span{Start: start, End: end}
	if !s.Valid() {
		return domain.Span{}, domain.NewFault("invalid", "invalid half-open key range")
	}
	return s, nil
}

func (s Server) health(w http.ResponseWriter, r *http.Request) {
	respond(w, 200, map[string]string{"status": "alive"})
}

func (s Server) ready(w http.ResponseWriter, r *http.Request) {
	err := s.Registry.Catalog.Pool.Ping(r.Context())
	if err != nil {
		err = domain.WrapFault("projection_unavailable", "catalog unavailable", err)
	}
	s.result(w, r, 200, map[string]string{"status": "ready"}, err)
}
