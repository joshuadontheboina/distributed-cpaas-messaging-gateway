package broker

import (
	"context"
	"encoding/json"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	"log"
	"time"
)

type Job struct {
	MessageID string `json:"message_id"`
}
type Publisher struct {
	DB  *pgxpool.Pool
	URL string
}

func (p *Publisher) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		if e := p.publishBatch(ctx); e != nil {
			log.Printf("outbox publish: %v", e)
			time.Sleep(2 * time.Second)
		}
	}
}
func (p *Publisher) publishBatch(ctx context.Context) error {
	conn, e := amqp.Dial(p.URL)
	if e != nil {
		return e
	}
	defer conn.Close()
	ch, e := conn.Channel()
	if e != nil {
		return e
	}
	defer ch.Close()
	if e = ch.ExchangeDeclare("messages", "direct", true, false, false, false, nil); e != nil {
		return e
	}
	q, e := ch.QueueDeclare("messages.main", true, false, false, false, amqp.Table{"x-dead-letter-exchange": "messages.dlx", "x-dead-letter-routing-key": "messages.dead"})
	if e != nil {
		return e
	}
	if e = ch.QueueBind(q.Name, "message", "messages", false, nil); e != nil {
		return e
	}
	if _, e = ch.QueueDeclare("messages.dead", true, false, false, false, nil); e != nil {
		return e
	}
	if e = ch.ExchangeDeclare("messages.dlx", "direct", true, false, false, false, nil); e != nil {
		return e
	}
	if e = ch.QueueBind("messages.dead", "messages.dead", "messages.dlx", false, nil); e != nil {
		return e
	}
	rows, e := p.DB.Query(ctx, `SELECT id,message_id FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 50`)
	if e != nil {
		return e
	}
	type item struct {
		id  int64
		mid string
	}
	items := []item{}
	for rows.Next() {
		var x item
		if e = rows.Scan(&x.id, &x.mid); e != nil {
			rows.Close()
			return e
		}
		items = append(items, x)
	}
	rows.Close()
	if e = rows.Err(); e != nil {
		return e
	}
	for _, x := range items {
		b, _ := json.Marshal(Job{x.mid})
		if e = ch.PublishWithContext(ctx, "messages", "message", false, false, amqp.Publishing{ContentType: "application/json", DeliveryMode: amqp.Persistent, Body: b}); e != nil {
			return e
		}
		if _, e = p.DB.Exec(ctx, `UPDATE outbox SET published_at=NOW() WHERE id=$1 AND published_at IS NULL`, x.id); e != nil {
			return e
		}
	}
	if len(items) == 0 {
		time.Sleep(700 * time.Millisecond)
	}
	return nil
}
