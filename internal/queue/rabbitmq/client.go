// Package rabbitmq implements service.Publisher and the worker-side consumer
// on top of RabbitMQ.
//
// Topology (all durable, declared idempotently on connect):
//
//	goflow.jobs        exchange -> goflow.jobs        queue  (work)
//	goflow.jobs.retry  exchange -> goflow.jobs.retry  queue  (TTL, then dead-letters back to goflow.jobs)
//	goflow.jobs.dead   exchange -> goflow.jobs.dead   queue  (terminal failures, kept for inspection)
package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Exchange, queue and routing-key names.
const (
	ExchangeJobs  = "goflow.jobs"
	ExchangeRetry = "goflow.jobs.retry"
	ExchangeDead  = "goflow.jobs.dead"
	QueueJobs     = "goflow.jobs"
	QueueRetry    = "goflow.jobs.retry"
	QueueDead     = "goflow.jobs.dead"
	routingKey    = "job"

	// RetryDelay is how long a failed job waits in the retry queue.
	RetryDelay = 10 * time.Second

	requeueBackoff = 2 * time.Second
	consumerTag    = "goflow-worker"
)

// Message is the payload sent through the broker. Only the job id travels on
// the wire; the source of truth for job data is PostgreSQL.
type Message struct {
	JobID uuid.UUID `json:"job_id"`
}

// Client owns one AMQP connection and a confirm-mode publishing channel.
type Client struct {
	conn *amqp.Connection
	log  *slog.Logger

	mu  sync.Mutex // amqp channels are not safe for concurrent publishing
	pub *amqp.Channel
}

// Dial connects to RabbitMQ and declares the topology.
func Dial(url string, log *slog.Logger) (*Client, error) {
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("dial rabbitmq: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("open channel: %w", err)
	}
	if err := declareTopology(ch); err != nil {
		_ = conn.Close()
		return nil, err
	}
	// Publisher confirms: Publish only returns nil once the broker has the message.
	if err := ch.Confirm(false); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("enable publisher confirms: %w", err)
	}
	return &Client{conn: conn, pub: ch, log: log}, nil
}

func declareTopology(ch *amqp.Channel) error {
	for _, ex := range []string{ExchangeJobs, ExchangeRetry, ExchangeDead} {
		if err := ch.ExchangeDeclare(ex, "direct", true, false, false, false, nil); err != nil {
			return fmt.Errorf("declare exchange %s: %w", ex, err)
		}
	}
	queues := []struct {
		name, exchange string
		args           amqp.Table
	}{
		{QueueJobs, ExchangeJobs, nil},
		{QueueRetry, ExchangeRetry, amqp.Table{
			"x-message-ttl":             int32(RetryDelay.Milliseconds()),
			"x-dead-letter-exchange":    ExchangeJobs,
			"x-dead-letter-routing-key": routingKey,
		}},
		{QueueDead, ExchangeDead, nil},
	}
	for _, q := range queues {
		if _, err := ch.QueueDeclare(q.name, true, false, false, false, q.args); err != nil {
			return fmt.Errorf("declare queue %s: %w", q.name, err)
		}
		if err := ch.QueueBind(q.name, routingKey, q.exchange, false, nil); err != nil {
			return fmt.Errorf("bind queue %s: %w", q.name, err)
		}
	}
	return nil
}

// Publish enqueues a job for execution.
func (c *Client) Publish(ctx context.Context, id uuid.UUID) error {
	return c.publish(ctx, ExchangeJobs, id)
}

// PublishRetry parks a job in the retry queue; it returns to the work queue after RetryDelay.
func (c *Client) PublishRetry(ctx context.Context, id uuid.UUID) error {
	return c.publish(ctx, ExchangeRetry, id)
}

// PublishDead moves a job to the dead-letter queue.
func (c *Client) PublishDead(ctx context.Context, id uuid.UUID) error {
	return c.publish(ctx, ExchangeDead, id)
}

func (c *Client) publish(ctx context.Context, exchange string, id uuid.UUID) error {
	body, err := json.Marshal(Message{JobID: id})
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	conf, err := c.pub.PublishWithDeferredConfirmWithContext(ctx, exchange, routingKey, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Timestamp:    time.Now(),
		Body:         body,
	})
	if err != nil {
		return fmt.Errorf("publish to %s: %w", exchange, err)
	}
	acked, err := conf.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("wait for broker confirm: %w", err)
	}
	if !acked {
		return fmt.Errorf("broker rejected message for %s", exchange)
	}
	return nil
}

// Consume processes messages from the work queue with `concurrency` parallel
// goroutines until ctx is cancelled (graceful: in-flight jobs finish first).
// fn follows the contract of service.Service.Process.
func (c *Client) Consume(ctx context.Context, concurrency int, fn func(context.Context, uuid.UUID) error) error {
	ch, err := c.conn.Channel()
	if err != nil {
		return fmt.Errorf("open consumer channel: %w", err)
	}
	// Prefetch = concurrency keeps every goroutine busy without hoarding messages.
	if err := ch.Qos(concurrency, 0, false); err != nil {
		return fmt.Errorf("set qos: %w", err)
	}
	msgs, err := ch.Consume(QueueJobs, consumerTag, false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("start consuming: %w", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for d := range msgs {
				c.handle(ctx, d, fn)
			}
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	select {
	case <-ctx.Done():
		_ = ch.Cancel(consumerTag, false) // stop new deliveries, let in-flight ones finish
		<-done
		return ch.Close()
	case <-done:
		return errors.New("rabbitmq consumer channel closed unexpectedly")
	}
}

func (c *Client) handle(ctx context.Context, d amqp.Delivery, fn func(context.Context, uuid.UUID) error) {
	var msg Message
	if err := json.Unmarshal(d.Body, &msg); err != nil || msg.JobID == uuid.Nil {
		c.log.Warn("discarding malformed message", "error", err, "body", string(d.Body))
		_ = d.Ack(false)
		return
	}
	// WithoutCancel: a shutdown signal must not abort a job that is already running.
	if err := fn(context.WithoutCancel(ctx), msg.JobID); err != nil {
		c.log.Error("processing failed, requeueing", "job_id", msg.JobID, "error", err)
		time.Sleep(requeueBackoff)
		_ = d.Nack(false, true)
		return
	}
	_ = d.Ack(false)
}

// Ping reports whether the AMQP connection is open.
func (c *Client) Ping(_ context.Context) error {
	if c.conn.IsClosed() {
		return errors.New("rabbitmq connection closed")
	}
	return nil
}

// Close closes the connection.
func (c *Client) Close() error { return c.conn.Close() }
