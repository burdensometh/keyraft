package delivery

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"keyraft/internal/catalog"
	"keyraft/internal/domain"
	"keyraft/internal/physical"
)

type Worker struct {
	Broker   Broker
	Catalog  catalog.Store
	Physical physical.Store
	Log      *slog.Logger
}

func (w Worker) Run(ctx context.Context, role string) error {
	var attempt func(context.Context) error
	switch role {
	case "publish":
		attempt = w.publish
	case "consume":
		attempt = w.consume
	default:
		return fmt.Errorf("unknown worker role %q", role)
	}
	delay := 100 * time.Millisecond
	for ctx.Err() == nil {
		started := time.Now()
		err := attempt(ctx)
		if ctx.Err() != nil {
			break
		}
		if err != nil {
			w.Log.Warn("projection worker reconnecting", "role", role, "error", err, "delay", delay)
		}
		if !pause(ctx, delay) {
			break
		}
		if time.Since(started) > 10*time.Second {
			delay = 100 * time.Millisecond
			continue
		}
		delay = min(delay*2, 3*time.Second)
	}
	return nil
}

func pause(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

const publisherLock = 72840153

func (w Worker) publish(ctx context.Context) error {
	db, err := w.Catalog.Pool.Acquire(ctx)
	if err != nil {
		return err
	}
	var elected bool
	if err := db.QueryRow(ctx, "SELECT pg_try_advisory_lock($1::bigint)", int64(publisherLock)).Scan(&elected); err != nil {
		db.Release()
		return err
	}
	if !elected {
		db.Release()
		pause(ctx, time.Second)
		return nil
	}
	defer func() {
		unlock, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if _, err := db.Exec(unlock, "SELECT pg_advisory_unlock($1::bigint)", int64(publisherLock)); err != nil {
			db.Hijack().Close(unlock)
			return
		}
		db.Release()
	}()
	c, err := w.Broker.dial(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	ch, err := c.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	if err := w.Broker.declare(ch); err != nil {
		return err
	}
	if err := ch.Confirm(false); err != nil {
		return err
	}
	returns := ch.NotifyReturn(make(chan amqp.Return, 1))
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	w.Log.Info("publisher elected", "queue", w.Broker.Queue)
	for ctx.Err() == nil {
		pending, ok, err := catalog.Next(ctx, db)
		if err != nil {
			return err
		}
		if !ok {
			select {
			case <-closed:
				return errors.New("publisher channel closed")
			default:
			}
			pause(ctx, 20*time.Millisecond)
			continue
		}
		if err := w.send(ctx, ch, returns, pending); err != nil {
			return err
		}
		if err := catalog.MarkPublished(ctx, db, pending.First); err != nil {
			return err
		}
	}
	return nil
}

func (w Worker) send(ctx context.Context, ch *amqp.Channel, returns <-chan amqp.Return, p catalog.Pending) error {
	send, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	conf, err := ch.PublishWithDeferredConfirmWithContext(send, "", w.Broker.Queue, true, false, amqp.Publishing{
		ContentType: "application/json", Type: wireType, DeliveryMode: amqp.Persistent,
		MessageId: fmt.Sprintf("%d-%d", p.First, p.Last), Body: p.Body,
	})
	if err != nil {
		return err
	}
	ok, err := conf.WaitContext(send)
	if err != nil {
		return err
	}
	select {
	case value, open := <-returns:
		if !open {
			return errors.New("publisher return channel closed")
		}
		return fmt.Errorf("mandatory delivery returned (%d): %s", value.ReplyCode, value.ReplyText)
	default:
	}
	if !ok {
		return errors.New("broker rejected publication")
	}
	return nil
}

func (w Worker) consume(ctx context.Context) error {
	c, err := w.Broker.dial(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	ch, err := c.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	if err := w.Broker.declare(ch); err != nil {
		return err
	}
	if err := ch.Qos(1, 0, false); err != nil {
		return err
	}
	feed, err := ch.ConsumeWithContext(ctx, w.Broker.Queue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	w.Log.Info("consumer listening", "queue", w.Broker.Queue)
	for {
		select {
		case <-ctx.Done():
			return nil
		case d, open := <-feed:
			if !open {
				return errors.New("projection delivery channel closed")
			}
			if err := w.consumeOne(ctx, d); err != nil {
				return err
			}
		}
	}
}

func (w Worker) consumeOne(ctx context.Context, m amqp.Delivery) error {
	env, err := domain.DecodeEvent(m.Body)
	if err != nil || m.Type != wireType || m.MessageId != fmt.Sprintf("%d-%d", env.First, env.Last) {
		w.Log.Error("invalid projection delivery quarantined", "id", m.MessageId)
		return m.Reject(false)
	}
	call, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	changed, err := w.Physical.Apply(call, env, m.Body)
	if err != nil {
		if nackErr := m.Nack(false, true); nackErr != nil {
			return errors.Join(err, nackErr)
		}
		return err
	}
	if err := m.Ack(false); err != nil {
		return err
	}
	if !changed {
		w.Log.Debug("projection redelivery recognized", "first", env.First, "last", env.Last)
	}
	return nil
}
