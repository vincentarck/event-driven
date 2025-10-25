package queue

import (
	"context"
	"encoding/json"

	amqp "github.com/rabbitmq/amqp091-go"
)

const QueueName = "edw.tasks"

// TaskMessage mirrors the payload we send to workers.
type TaskMessage struct {
	ExecutionID     string                 `json:"execution_id"`
	TaskID          string                 `json:"task_id"`
	TaskName        string                 `json:"task_name"`
	TaskType        string                 `json:"task_type"`
	Params          map[string]any         `json:"params"`
	CallbackBaseURL string                 `json:"callback_base_url"`
}

type Publisher struct {
	conn    *amqp.Connection
	channel *amqp.Channel
}

func NewPublisher(url string) (*Publisher, error) {
	conn, err := amqp.Dial(url)
	if err != nil { return nil, err }
	ch, err := conn.Channel()
	if err != nil { conn.Close(); return nil, err }
	if _, err := ch.QueueDeclare(QueueName, true, false, false, false, nil); err != nil {
		ch.Close(); conn.Close(); return nil, err
	}
	// prefetch 1 for fairness
	_ = ch.Qos(1, 0, false)
	return &Publisher{conn: conn, channel: ch}, nil
}

func (p *Publisher) Close() {
	if p == nil { return }
	if p.channel != nil { _ = p.channel.Close() }
	if p.conn != nil { _ = p.conn.Close() }
}

func (p *Publisher) PublishTask(ctx context.Context, msg TaskMessage) error {
	b, err := json.Marshal(msg)
	if err != nil { return err }
	return p.channel.PublishWithContext(ctx, "", QueueName, false, false, amqp.Publishing{
		ContentType:  "application/json",
		Body:         b,
		DeliveryMode: amqp.Persistent,
	})
}
