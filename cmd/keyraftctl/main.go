package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"keyraft/internal/domain"
	"keyraft/internal/httpapi"
	"keyraft/internal/registry"
)

type cli struct {
	client *httpapi.Client
	input  io.Reader
	out    io.Writer
	diag   io.Writer
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		if errors.Is(err, context.Canceled) {
			os.Exit(130)
		}
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, in io.Reader, out, diag io.Writer) error {
	flags := flag.NewFlagSet("keyraftctl", flag.ContinueOnError)
	flags.SetOutput(diag)
	address := flags.String("url", defaultURL(), "gateway URL")
	flags.Usage = func() {
		fmt.Fprintln(diag, "Usage: keyraftctl [-url URL] {state|broker|locations|inventory|history|receipt|put|delete|ingest|export|audit|check-export|diff-exports|move}")
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() < 1 {
		flags.Usage()
		return errors.New("specify a command")
	}
	client, err := httpapi.Connect(*address, os.Getenv("KEYRAFT_OPERATOR_TOKEN"))
	if err != nil {
		return err
	}
	app := cli{client: client, input: in, out: out, diag: diag}
	switch name, remaining := flags.Arg(0), flags.Args()[1:]; name {
	case "state", "broker", "publication":
		if len(remaining) != 0 {
			return fmt.Errorf("usage: %s", name)
		}
		return app.display(ctx, "/v1/admin/"+name)
	case "locations":
		return app.locate(ctx, remaining)
	case "inventory":
		return app.inventory(ctx, remaining)
	case "history":
		return app.history(ctx, remaining)
	case "receipt":
		if len(remaining) != 2 || !domain.Identifier(remaining[0], 48) || !domain.Identifier(remaining[1], 96) {
			return errors.New("usage: receipt <client> <request>")
		}
		return app.display(ctx, "/v1/receipts/"+url.PathEscape(remaining[0])+"/"+url.PathEscape(remaining[1]))
	case "put", "delete":
		return app.change(ctx, name, remaining)
	case "ingest":
		return app.ingest(ctx, remaining)
	case "export", "audit":
		return app.stream(ctx, name, remaining)
	case "check-export":
		return app.checkExport(ctx, remaining)
	case "diff-exports":
		return app.diffExports(ctx, remaining)
	case "move":
		return app.move(ctx, remaining)
	default:
		return fmt.Errorf("unknown command %q", name)
	}
}

func defaultURL() string {
	if u := os.Getenv("KEYRAFT_URL"); u != "" {
		return u
	}
	return "http://127.0.0.1:8080"
}

func (a cli) flags(name string) *flag.FlagSet {
	f := flag.NewFlagSet(name, flag.ContinueOnError)
	f.SetOutput(a.diag)
	return f
}

func (a cli) print(value any) error {
	output := json.NewEncoder(a.out)
	output.SetIndent("", "  ")
	return output.Encode(value)
}

func (a cli) display(ctx context.Context, path string) error {
	var out json.RawMessage
	if err := a.client.Request(ctx, http.MethodGet, path, nil, &out); err != nil {
		return err
	}
	return a.print(out)
}

type spanFlags struct {
	start *int64
	end   *int64
}

func withSpan(f *flag.FlagSet) spanFlags {
	return spanFlags{
		start: f.Int64("start", domain.MinKey, "inclusive start key"),
		end:   f.Int64("end", domain.MaxKey, "exclusive end key"),
	}
}

func (s spanFlags) span() (domain.Span, error) {
	span := domain.Span{Start: *s.start, End: *s.end}
	if !span.Valid() {
		return span, fmt.Errorf("invalid range [%d,%d)", span.Start, span.End)
	}
	return span, nil
}

func (a cli) locate(ctx context.Context, args []string) error {
	f := a.flags("locations")
	opts := withSpan(f)
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("locations takes range flags only")
	}
	span, err := opts.span()
	if err != nil {
		return err
	}
	return a.display(ctx, fmt.Sprintf("/v1/admin/locations?start=%d&end=%d", span.Start, span.End))
}

func (a cli) history(ctx context.Context, args []string) error {
	f := a.flags("history")
	before := f.Int64("before", 0, "exclusive sequence ceiling; zero starts at head")
	limit := f.Int("limit", 30, "maximum number of revisions")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 1 || *before < 0 || *limit < 1 || *limit > domain.MaxPage {
		return errors.New("usage: history [-before sequence] [-limit revisions] <key>")
	}
	key, err := parseKey(f.Arg(0))
	if err != nil {
		return err
	}
	return a.display(ctx, fmt.Sprintf("/v1/records/%d/history?before=%d&limit=%d", key, *before, *limit))
}

func parseKey(raw string) (int64, error) {
	key, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || !domain.Whole().Contains(key) {
		return 0, fmt.Errorf("key %q outside registry", raw)
	}
	return key, nil
}

func (a cli) change(ctx context.Context, verb string, args []string) error {
	f := a.flags(verb)
	name := f.String("client", "operator", "client identity")
	request := f.String("request", "", "request identity for safe retry")
	revision := f.Int64("if-revision", -1, "optional expected current key revision")
	if err := f.Parse(args); err != nil {
		return err
	}
	deleting := verb == "delete"
	expected := 2
	if deleting {
		expected = 1
	}
	if f.NArg() != expected || *revision < -1 || *request == "" {
		return fmt.Errorf("%s requires a request identity and %d positional argument(s)", verb, expected)
	}
	key, err := parseKey(f.Arg(0))
	if err != nil {
		return err
	}
	change := domain.Change{Key: key, Value: f.Arg(1), Delete: deleting}
	if *revision >= 0 {
		change.IfRevision = revision
	}
	req := domain.WriteRequest{Client: *name, Request: *request, Changes: []domain.Change{change}}
	if err := req.Validate(); err != nil {
		return err
	}
	receipt, err := a.client.Write(ctx, req)
	if err != nil {
		return err
	}
	return a.print(receipt)
}

func parseMove(text string) (int64, error) {
	id, err := strconv.ParseInt(text, 10, 64)
	if err != nil || id <= 1 {
		return 0, fmt.Errorf("invalid migration ID %q", text)
	}
	return id, nil
}

func pending(err error) bool {
	var fault *domain.Fault
	return errors.As(err, &fault) && fault.Code == "sequence_pending"
}

func withViewID(view domain.View) error {
	if len(view.ID) != 32 {
		return errors.New("gateway returned an invalid view ID")
	}
	return view.Validate()
}

func sameView(want, got domain.View) bool {
	if want.ID != got.ID || want.AsOf != got.AsOf || want.Revision != got.Revision || want.Span != got.Span || len(want.Parts) != len(got.Parts) {
		return false
	}
	for i, p := range want.Parts {
		if got.Parts[i] != p {
			return false
		}
	}
	return true
}

func newViewBounds(span domain.Span, floor int64, ttl int) registry.OpenRequest {
	return registry.OpenRequest{Span: span, Minimum: floor, TTLSeconds: ttl}
}
