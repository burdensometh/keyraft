package httpapi

import (
	"net/http"

	"keyraft/internal/domain"
	"keyraft/internal/registry"
)

func (s Server) write(w http.ResponseWriter, r *http.Request) {
	var body domain.WriteRequest
	if err := decode(w, r, &body); err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	result, err := s.Registry.Write(r.Context(), body)
	status := http.StatusCreated
	if result.Replayed {
		status = http.StatusOK
	}
	s.result(w, r, status, result, err)
}

func (s Server) current(w http.ResponseWriter, r *http.Request) {
	span, err := interval(r)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	minimum, err := number(r, "minimum_sequence", 0)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	limit, err := bounded(r, "limit", 50, domain.MaxPage)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	page, err := s.Registry.Current(r.Context(), registry.OpenRequest{Span: span, Minimum: minimum}, limit)
	s.result(w, r, http.StatusOK, page, err)
}

func readKey(r *http.Request) (int64, error) {
	key, err := integer("key", r.PathValue("key"))
	if err != nil {
		return 0, err
	}
	if !domain.Whole().Contains(key) {
		return 0, domain.NewFault("invalid", "key outside registry")
	}
	return key, nil
}

func (s Server) key(w http.ResponseWriter, r *http.Request) {
	key, err := readKey(r)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	minimum, err := number(r, "minimum_sequence", 0)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	page, err := s.Registry.Current(r.Context(), registry.OpenRequest{
		Span: domain.Span{Start: key, End: key + 1}, Minimum: minimum,
	}, 1)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	if len(page.Rows) == 0 {
		s.result(w, r, 0, nil, domain.NewFault("not_found", "key is absent at the current water mark"))
		return
	}
	s.result(w, r, 200, struct {
		Row  domain.Version `json:"row"`
		View domain.View    `json:"view"`
	}{page.Rows[0], page.View}, nil)
}

func (s Server) history(w http.ResponseWriter, r *http.Request) {
	key, err := readKey(r)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	before, limit, err := historyArgs(r)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	rows, err := s.Registry.Catalog.History(r.Context(), key, before, limit)
	s.result(w, r, 200, list{Items: rows}, err)
}

func (s Server) receipt(w http.ResponseWriter, r *http.Request) {
	client, request := r.PathValue("client"), r.PathValue("request")
	if !domain.Identifier(client, 48) || !domain.Identifier(request, 96) {
		s.result(w, r, 0, nil, domain.NewFault("invalid", "invalid receipt identity"))
		return
	}
	result, err := s.Registry.Catalog.LookupReceipt(r.Context(), client, request)
	s.result(w, r, 200, result, err)
}

func (s Server) open(w http.ResponseWriter, r *http.Request) {
	var req registry.OpenRequest
	if err := decode(w, r, &req); err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	view, err := s.Registry.Open(r.Context(), req)
	s.result(w, r, http.StatusCreated, view, err)
}

func pageArgs(r *http.Request) (int64, int, error) {
	after, err := number(r, "after", domain.BeforeFirst)
	if err != nil {
		return 0, 0, err
	}
	size, err := bounded(r, "limit", 50, domain.MaxPage)
	return after, size, err
}

func (s Server) page(w http.ResponseWriter, r *http.Request) {
	after, limit, err := pageArgs(r)
	if err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	result, err := s.Registry.Page(r.Context(), r.PathValue("id"), after, limit)
	s.result(w, r, http.StatusOK, result, err)
}

func (s Server) renew(w http.ResponseWriter, r *http.Request) {
	var req struct {
		TTLSeconds int `json:"ttl_seconds"`
	}
	if err := decode(w, r, &req); err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	result, err := s.Registry.Renew(r.Context(), r.PathValue("id"), req.TTLSeconds)
	s.result(w, r, http.StatusOK, result, err)
}

func (s Server) release(w http.ResponseWriter, r *http.Request) {
	if err := s.Registry.Release(r.Context(), r.PathValue("id")); err != nil {
		s.result(w, r, 0, nil, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
