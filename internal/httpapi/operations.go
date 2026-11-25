package httpapi

import (
	"net/http"

	"keyraft/internal/domain"
	"keyraft/internal/migrate"
	"keyraft/internal/physical"
)

func (s Server) publication(w http.ResponseWriter, r *http.Request) {
	var sequence *int64
	p, err := physical.Checkpoint(r.Context(), s.Registry.Physical.B)
	if err == nil {
		sequence = &p.Sequence
	}
	result, err := s.Registry.Catalog.Publication(r.Context(), sequence)
	s.result(w, r, http.StatusOK, result, err)
}

func (s Server) preview(w http.ResponseWriter, r *http.Request) {
	var plan migrate.Plan
	if err := decode(w, r, &plan); err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	result, err := s.Migration.Preview(r.Context(), plan)
	s.result(w, r, http.StatusOK, result, err)
}

func (s Server) readiness(w http.ResponseWriter, r *http.Request) {
	id, err := moveID(r)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	result, err := s.Migration.Assess(r.Context(), id)
	s.result(w, r, http.StatusOK, result, err)
}

func (s Server) inventory(w http.ResponseWriter, r *http.Request) {
	site := domain.Site(r.PathValue("site"))
	limit, err := bounded(r, "limit", 100, domain.MaxPage)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	result, err := s.Registry.Physical.Inventory(r.Context(), site, r.URL.Query().Get("after"), limit)
	s.result(w, r, http.StatusOK, result, err)
}
