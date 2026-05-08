# Assignment 3 — Microservices with RabbitMQ

## Architecture

```
┌──────────────┐     ┌──────────────────┐     ┌─────────────────────┐
│  order-service│     │  payment-service │     │ notification-service│
│   :8080       │     │   :8081          │     │                     │
│              │     │                  │     │                     │
│ POST /orders │     │ POST /pay        │     │ listens on queue    │
│              │     │                  │     │                     │
└──────────────┘     └────────┬─────────┘     └──────────▲──────────┘
                              │                          │
                              │  publish event           │  consume event
                              ▼                          │
                     ┌──────────────────┐                │
                     │    RabbitMQ      │                │
                     │  :5672 / :15672  │────────────────┘
                     │                  │
                     │ queue:           │
                     │ payment.completed│
                     └──────────────────┘
```

Flow:
1. User creates order via `order-service`
2. User pays via `payment-service` (`POST /pay`)
3. `payment-service` publishes event to RabbitMQ queue `payment.completed`
4. `notification-service` consumes the event and prints notification

## Quick Start

```bash
docker-compose up --build
```

Wait for all services to start, then test:

```bash
# create a payment
curl -X POST http://localhost:8081/pay \
  -H "Content-Type: application/json" \
  -d '{"order_id": 1, "amount": 99.99, "customer_email": "user@example.com"}'
```

Check `notification-service` logs — you should see:

```
[Notification] Sent email to user@example.com for Order #1. Amount: $99.99
```

RabbitMQ management UI: http://localhost:15672 (guest/guest)

## Project Structure

```
assignment3/
├── docker-compose.yml
├── README.md
├── order-service/
│   ├── Dockerfile
│   ├── go.mod
│   └── main.go
├── payment-service/
│   ├── Dockerfile
│   ├── go.mod
│   └── main.go
└── notification-service/
    ├── Dockerfile
    ├── go.mod
    └── main.go
```

## How ACK Works

When `autoAck = false`, RabbitMQ waits for the consumer to explicitly acknowledge the message.

- After processing the message, consumer calls `msg.Ack(false)` — tells RabbitMQ "I'm done, you can delete this message"
- If consumer crashes before calling Ack — RabbitMQ keeps the message and redelivers it to another consumer
- `msg.Nack(false, false)` — reject message without requeuing (for broken messages)

This guarantees **at-least-once delivery** — a message is never lost, but might be delivered twice (hence idempotency).

## How Idempotency Works

Since ACK is manual, a message can be delivered more than once (e.g., consumer crashes after processing but before ACK).

`notification-service` uses `sync.Map` to track already-processed message IDs:

```go
// if we already processed this message id — skip it
if _, ok := processed.Load(event.ID); ok {
    msg.Ack(false) // still ack so it leaves the queue
    return
}
processed.Store(event.ID, true)
```

This way, even if the same message arrives twice, we only print the notification once.

Note: `sync.Map` is in-memory only. If the service restarts, the map is empty and messages can be processed again. For a real system you'd use a database, but for this assignment it's fine.

## Why Queue is Durable

When we declare a queue with `durable = true`:

```go
queue, err := ch.QueueDeclare(
    "payment.completed",
    true,  // durable
    ...
)
```

RabbitMQ saves the queue metadata to disk. If RabbitMQ restarts, the queue still exists.

Without `durable = true`, the queue would be lost on restart and all messages in it would be gone.

Note: for messages to survive restarts too, you also need to set `DeliveryMode: amqp.Persistent` in `amqp.Publishing`. In this project we don't do that for simplicity.
