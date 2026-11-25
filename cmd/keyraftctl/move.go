package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"keyraft/internal/domain"
	"keyraft/internal/migrate"
)

func (a cli) move(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: move {list|start|get|copy|verify|cutover|finish|revert|cleanup|advance|watch}")
	}
	verb, rest := args[0], args[1:]
	switch verb {
	case "list":
		if len(rest) != 0 {
			return errors.New("usage: move list")
		}
		return a.display(ctx, "/v1/admin/moves")
	case "start":
		return a.startMove(ctx, rest)
	case "preview":
		return a.preview(ctx, rest)
	case "readiness":
		return a.readiness(ctx, rest)
	case "watch":
		return a.watch(ctx, rest)
	case "advance":
		return a.advance(ctx, rest)
	case "get":
		if len(rest) != 1 {
			return errors.New("usage: move get <id>")
		}
		id, err := parseMove(rest[0])
		if err != nil {
			return err
		}
		result, err := a.client.Move(ctx, id)
		if err != nil {
			return err
		}
		return a.print(result)
	case "copy", "verify", "cutover", "finish", "revert", "cleanup":
		return a.moveAction(ctx, verb, rest)
	default:
		return fmt.Errorf("unknown move command %q", verb)
	}
}

func (a cli) startMove(ctx context.Context, args []string) error {
	f := a.flags("move start")
	bounds := withSpan(f)
	dst := f.String("to", "", "destination site (a or b)")
	route := f.Int64("route", 0, "require current route revision")
	if err := f.Parse(args); err != nil {
		return err
	}
	span, err := bounds.span()
	if err != nil {
		return err
	}
	dest := domain.Site(*dst)
	if f.NArg() != 0 || !dest.Valid() || *route < 0 {
		return errors.New("usage: move start -start N -end N -to {a|b} [-route N]")
	}
	out, err := a.client.Start(ctx, migrate.Plan{Span: span, Destination: dest, ExpectedRoute: *route})
	if err != nil {
		return err
	}
	return a.print(out)
}

func (a cli) moveAction(ctx context.Context, action string, args []string) error {
	f := a.flags("move " + action)
	size := f.Int("batch", 100, "keys per bounded step")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 1 || *size < 1 || *size > domain.MaxPage {
		return errors.New("expected a migration ID after flags and a valid batch size")
	}
	id, err := parseMove(f.Arg(0))
	if err != nil {
		return err
	}
	var out json.RawMessage
	if err := a.client.MoveAction(ctx, id, action, *size, &out); err != nil {
		return err
	}
	return a.print(out)
}

type policy struct {
	page    int
	publish bool
	finish  bool
	cleanup bool
	delay   time.Duration
	timeout time.Duration
}

func (a cli) advance(ctx context.Context, args []string) error {
	f := a.flags("move advance")
	size := f.Int("batch", 100, "keys per bounded step")
	publish := f.Bool("publish", false, "publish the verified target")
	finish := f.Bool("finish", false, "close rollback window")
	cleanup := f.Bool("cleanup", false, "remove unpinned retired records")
	delay := f.Duration("interval", 100*time.Millisecond, "pause between steps")
	timeout := f.Duration("wait", time.Minute, "total allowed time")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 1 || *size < 1 || *size > domain.MaxPage || *delay < 10*time.Millisecond || *timeout <= 0 {
		return errors.New("invalid advance arguments")
	}
	id, err := parseMove(f.Arg(0))
	if err != nil {
		return err
	}
	mode := policy{page: *size, publish: *publish, finish: *finish, cleanup: *cleanup, delay: *delay, timeout: *timeout}
	return a.executePlan(ctx, id, mode)
}

func nextAction(move domain.Move, mode policy) string {
	switch move.Phase {
	case domain.Copying:
		return "copy"
	case domain.Copied:
		return "verify"
	case domain.Verified:
		if mode.publish {
			return "cutover"
		}
	case domain.Cutover:
		if mode.finish {
			return "finish"
		}
	case domain.Finalized, domain.Reverted:
		if mode.cleanup && !move.Cleaned {
			return "cleanup"
		}
	}
	return ""
}

type advanceEvent struct {
	Action string `json:"action"`
	Result any    `json:"result"`
}

func (a cli) executePlan(ctx context.Context, id int64, mode policy) error {
	wait, cancel := context.WithTimeout(ctx, mode.timeout)
	defer cancel()
	enc := json.NewEncoder(a.out)
	lastPins := int64(-1)
	for wait.Err() == nil {
		m, err := a.client.Move(wait, id)
		if err != nil {
			return err
		}
		action := nextAction(m, mode)
		if action == "" {
			return enc.Encode(advanceEvent{Action: "done", Result: m})
		}
		result, err := a.advanceStep(wait, id, action, mode.page)
		if err != nil {
			if !pending(err) {
				return err
			}
		} else {
			if cleanup, pins := result.(*migrate.Cleanup); !pins || cleanup.Pins == 0 || cleanup.Pins != lastPins {
				if err := enc.Encode(advanceEvent{Action: action, Result: result}); err != nil {
					return err
				}
				if pins {
					lastPins = cleanup.Pins
				}
			}
		}
		if err := sleep(wait, mode.delay); err != nil {
			return fmt.Errorf("advance %d waiting after %s: %w", id, action, err)
		}
	}
	return wait.Err()
}

func (a cli) advanceStep(ctx context.Context, id int64, action string, limit int) (any, error) {
	var out any
	switch action {
	case "verify":
		out = &migrate.Verification{}
	case "cleanup":
		out = &migrate.Cleanup{}
	default:
		out = &domain.Move{}
	}
	return out, a.client.MoveAction(ctx, id, action, limit, out)
}

func (a cli) watch(ctx context.Context, args []string) error {
	f := a.flags("move watch")
	delay := f.Duration("interval", time.Second, "poll period")
	timeout := f.Duration("wait", time.Minute, "total allowed time")
	stopClean := f.Bool("clean", false, "wait for physical cleanup after terminal phase")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 1 || *delay < 100*time.Millisecond || *timeout <= 0 {
		return errors.New("invalid watch arguments")
	}
	id, err := parseMove(f.Arg(0))
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	enc := json.NewEncoder(a.out)
	var previous time.Time
	for ctx.Err() == nil {
		result, err := a.client.Move(ctx, id)
		if err != nil {
			return err
		}
		if !result.ChangedAt.Equal(previous) {
			if err := enc.Encode(result); err != nil {
				return err
			}
			previous = result.ChangedAt
		}
		if !result.Active() && (!*stopClean || result.Cleaned) {
			return nil
		}
		if err := sleep(ctx, *delay); err != nil {
			return err
		}
	}
	return ctx.Err()
}
