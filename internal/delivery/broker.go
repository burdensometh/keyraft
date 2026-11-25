package delivery

import (
	"context"
	"fmt"
	"net"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"keyraft/internal/domain"
)

type Broker struct {
	URL   string
	Queue string
}

const wireType = "keyraft.projection.v1"

func (b Broker) dial(ctx context.Context) (*amqp.Connection, error) {
	if !domain.Identifier(b.Queue, 72) {
		return nil, fmt.Errorf("bad queue identifier")
	}
	dialer := net.Dialer{Timeout: 5 * time.Second}
	return amqp.DialConfig(b.URL, amqp.Config{
		Heartbeat: 8 * time.Second,
		Dial: func(network, address string) (net.Conn, error) {
			c, err := dialer.DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			if err := c.SetDeadline(time.Now().Add(8 * time.Second)); err != nil {
				c.Close()
				return nil, err
			}
			return c, nil
		},
	})
}

func (b Broker) declare(ch *amqp.Channel) error {
	quarantine := b.Queue + ".quarantine"
	if _, err := ch.QueueDeclare(quarantine, true, false, false, false, nil); err != nil {
		return err
	}
	_, err := ch.QueueDeclare(b.Queue, true, false, false, false, amqp.Table{
		"x-single-active-consumer":  true,
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": quarantine,
	})
	return err
}

func (b Broker) Init(ctx context.Context) error {
	c, err := b.dial(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	ch, err := c.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	return b.declare(ch)
}

type QueueStats struct {
	Name       string `json:"name"`
	Waiting    int    `json:"waiting"`
	Consumers  int    `json:"consumers"`
	Quarantine int    `json:"quarantine"`
}

func (b Broker) Inspect(ctx context.Context) (QueueStats, error) {
	c, err := b.dial(ctx)
	if err != nil {
		return QueueStats{}, err
	}
	defer c.Close()
	ch, err := c.Channel()
	if err != nil {
		return QueueStats{}, err
	}
	defer ch.Close()
	queue, err := ch.QueueInspect(b.Queue)
	if err != nil {
		return QueueStats{}, err
	}
	failure, err := ch.QueueInspect(b.Queue + ".quarantine")
	if err != nil {
		return QueueStats{}, err
	}
	return QueueStats{Name: queue.Name, Waiting: queue.Messages, Consumers: queue.Consumers, Quarantine: failure.Messages}, nil
}
