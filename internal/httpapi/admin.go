package httpapi

import (
	"crypto/subtle"
	"net/http"
	"strings"

	"keyraft/internal/catalog"
	"keyraft/internal/domain"
	"keyraft/internal/migrate"
)

func (s Server) admin(fn http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || s.AdminToken == "" || subtle.ConstantTimeCompare([]byte(token), []byte(s.AdminToken)) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			s.result(w, r, 0, nil, domain.NewFault("unauthorized", "operator credentials required"))
			return
		}
		fn(w, r)
	}
}

type list struct {
	Items any `json:"items"`
}

func historyArgs(r *http.Request) (int64, int, error) {
	before, err := number(r, "before", 0)
	if err != nil {
		return 0, 0, err
	}
	if before < 0 {
		return 0, 0, domain.NewFault("invalid", "negative history cursor")
	}
	size, err := bounded(r, "limit", 30, domain.MaxPage)
	return before, size, err
}

func (s Server) state(w http.ResponseWriter, r *http.Request) {
	state, err := s.Registry.Status(r.Context())
	s.result(w, r, 200, state, err)
}

func (s Server) routes(w http.ResponseWriter, r *http.Request) {
	before, limit, err := historyArgs(r)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	result, err := s.Registry.Catalog.RouteHistory(r.Context(), before, limit)
	s.result(w, r, 200, list{Items: result}, err)
}

func (s Server) queue(w http.ResponseWriter, r *http.Request) {
	result, err := s.Broker.Inspect(r.Context())
	if err != nil {
		err = domain.WrapFault("projection_unavailable", "message broker unavailable", err)
	}
	s.result(w, r, 200, result, err)
}

func (s Server) locations(w http.ResponseWriter, r *http.Request) {
	span, err := interval(r)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	result, err := s.Registry.Location(r.Context(), span)
	s.result(w, r, 200, list{Items: result}, err)
}

func (s Server) audit(w http.ResponseWriter, r *http.Request) {
	after, size, err := pageArgs(r)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	result, err := s.Registry.Audit(r.Context(), r.PathValue("id"), after, size)
	s.result(w, r, 200, result, err)
}

func (s Server) sweep(w http.ResponseWriter, r *http.Request) {
	limit, err := bounded(r, "limit", 100, domain.MaxPage)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	size, err := s.Registry.Sweep(r.Context(), limit)
	s.result(w, r, 200, map[string]int64{"deleted": size}, err)
}

func moveID(r *http.Request) (int64, error) {
	id, err := integer("migration identity", r.PathValue("id"))
	if err != nil {
		return 0, err
	}
	if id <= 1 {
		return 0, domain.NewFault("invalid", "invalid migration identity")
	}
	return id, nil
}

func (s Server) start(w http.ResponseWriter, r *http.Request) {
	var req migrate.Plan
	if err := decode(w, r, &req); err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	move, err := s.Migration.Start(r.Context(), req)
	s.result(w, r, http.StatusCreated, move, err)
}

func (s Server) moves(w http.ResponseWriter, r *http.Request) {
	before, limit, err := historyArgs(r)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	result, err := s.Registry.Catalog.MoveHistory(r.Context(), before, limit)
	s.result(w, r, 200, list{Items: result}, err)
}

func (s Server) move(w http.ResponseWriter, r *http.Request) {
	id, err := moveID(r)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	result, err := catalog.FindMove(r.Context(), s.Registry.Catalog.Pool, id)
	s.result(w, r, 200, result, err)
}

func (s Server) act(w http.ResponseWriter, r *http.Request) {
	id, err := moveID(r)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	action := r.PathValue("action")
	ctx := r.Context()
	switch action {
	case "copy", "verify", "cleanup":
		size, err := bounded(r, "limit", 100, domain.MaxPage)
		if err != nil {
			s.result(w, r, 0, nil, err)
			return
		}
		switch action {
		case "copy":
			m, err := s.Migration.Copy(ctx, id, size)
			s.result(w, r, 200, m, err)
		case "verify":
			check, err := s.Migration.Verify(ctx, id, size)
			s.result(w, r, 200, check, err)
		case "cleanup":
			cleanup, err := s.Migration.Cleanup(ctx, id, size)
			s.result(w, r, 200, cleanup, err)
		}
	case "cutover", "finish", "revert":
		m, err := s.Migration.UpdateRoute(ctx, id, action)
		s.result(w, r, 200, m, err)
	default:
		s.result(w, r, 0, nil, domain.NewFault("not_found", "unknown migration action"))
	}
}
