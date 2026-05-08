package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"

	amqp "github.com/rabbitmq/amqp091-go"
)

// payment event that we receive from the queue
type PaymentEvent struct {
	ID            string  `json:"id"`
	OrderID       int     `json:"order_id"`
	Amount        float64 `json:"amount"`
	CustomerEmail string  `json:"customer_email"`
	Status        string  `json:"status"`
}

// store already processed message ids to avoid duplicates
var processed sync.Map

func main() {
	rabbitURL := os.Getenv("RABBITMQ_URL")
	if rabbitURL == "" {
		rabbitURL = "amqp://guest:guest@localhost:5672/"
	}

	// connect to rabbitmq
	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		log.Fatalf("failed to connect to RabbitMQ: %v", err)
	}
	defer conn.Close()

	// create channel
	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("failed to open channel: %v", err)
	}
	defer ch.Close()

	// declare durable queue
	queue, err := ch.QueueDeclare(
		"payment.completed", // name
		true,                // durable - queue survives restart
		false,               // autoDelete
		false,               // exclusive
		false,               // noWait
		nil,                 // args
	)
	if err != nil {
		log.Fatalf("failed to declare queue: %v", err)
	}

	// consume messages, autoAck = false
	msgs, err := ch.Consume(
		queue.Name, // queue
		"",         // consumer tag
		false,      // autoAck - we ack manually
		false,      // exclusive
		false,      // noLocal
		false,      // noWait
		nil,        // args
	)
	if err != nil {
		log.Fatalf("failed to register consumer: %v", err)
	}

	// graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-stop
		fmt.Println("\nshutting down notification-service...")
		cancel()
	}()

	fmt.Println("notification-service started, waiting for messages...")

	// process messages
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-msgs:
			if !ok {
				return
			}
			handleMessage(msg)
		}
	}
}

func handleMessage(msg amqp.Delivery) {
	var event PaymentEvent
	if err := json.Unmarshal(msg.Body, &event); err != nil {
		log.Printf("failed to parse message: %v", err)
		msg.Nack(false, false) // don't requeue broken messages
		return
	}

	// idempotency check - avoid duplicate messages
	if _, alreadyProcessed := processed.Load(event.ID); alreadyProcessed {
		fmt.Printf("[Notification] Skipping duplicate message %s\n", event.ID)
		msg.Ack(false) // ack anyway so it leaves the queue
		return
	}

	// mark as processed
	processed.Store(event.ID, true)

	// print notification
	fmt.Printf("[Notification] Sent email to %s for Order #%d. Amount: $%.2f\n",
		event.CustomerEmail, event.OrderID, event.Amount)

	// manual ack
	msg.Ack(false)
}
