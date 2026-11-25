package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"

	"keyraft/internal/domain"
	"keyraft/internal/migrate"
	"keyraft/internal/physical"
)

func (a cli) inventory(ctx context.Context, args []string) error {
	f := a.flags("inventory")
	limit := f.Int("limit", 100, "relations per page")
	all := f.Bool("all", false, "follow the entire inventory")
	start := f.String("after", "", "exclusive table name cursor")
	if err := f.Parse(args); err != nil {
		return err
	}
	site := domain.Site(f.Arg(0))
	if f.NArg() != 1 || !site.Valid() || *limit < 1 || *limit > domain.MaxPage || len(*start) > 64 {
		return errors.New("usage: inventory [-limit N] [-all] [-after table] {a|b}")
	}
	after := *start
	for {
		var result physical.Inventory
		path := fmt.Sprintf("/v1/admin/inventory/%s?limit=%d&after=%s", site, *limit, url.QueryEscape(after))
		if err := a.client.Request(ctx, http.MethodGet, path, nil, &result); err != nil {
			return err
		}
		if result.Site != site {
			return errors.New("inventory returned a different physical site")
		}
		if err := a.print(result); err != nil {
			return err
		}
		if !*all || result.Next == "" {
			return nil
		}
		if result.Next <= after {
			return errors.New("non-advancing inventory cursor")
		}
		after = result.Next
	}
}

func (a cli) preview(ctx context.Context, args []string) error {
	f := a.flags("move preview")
	bounds := withSpan(f)
	dst := f.String("to", "", "destination site")
	route := f.Int64("route", 0, "check this current route revision")
	if err := f.Parse(args); err != nil {
		return err
	}
	span, err := bounds.span()
	if err != nil {
		return err
	}
	site := domain.Site(*dst)
	if f.NArg() != 0 || !site.Valid() || *route < 0 {
		return errors.New("usage: move preview -start N -end N -to {a|b}")
	}
	input := migrate.Plan{Span: span, Destination: site, ExpectedRoute: *route}
	var result migrate.Preview
	if err := a.client.Request(ctx, http.MethodPost, "/v1/admin/moves/preview", input, &result); err != nil {
		return err
	}
	return a.print(result)
}

func (a cli) readiness(ctx context.Context, args []string) error {
	if len(args) != 1 {
		return errors.New("usage: move readiness <id>")
	}
	id, err := parseMove(args[0])
	if err != nil {
		return err
	}
	path := fmt.Sprintf("/v1/admin/moves/%d/readiness", id)
	return a.display(ctx, path)
}
