package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	amqp "github.com/rabbitmq/amqp091-go"
)

// order struct - just a simple one
type Order struct {
	ID            int     `json:"id"`
	Item          string  `json:"item"`
	Amount        float64 `json:"amount"`
	CustomerEmail string  `json:"customer_email"`
	Status        string  `json:"status"`
}

var ch *amqp.Channel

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
	ch, err = conn.Channel()
	if err != nil {
		log.Fatalf("failed to open channel: %v", err)
	}
	defer ch.Close()

	// declare durable queue
	_, err = ch.QueueDeclare(
		"payment.completed", // name
		true,                // durable
		false,               // autoDelete
		false,               // exclusive
		false,               // noWait
		nil,                 // args
	)
	if err != nil {
		log.Fatalf("failed to declare queue: %v", err)
	}

	// http handlers
	http.HandleFunc("/orders", handleCreateOrder)

	// graceful shutdown
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-stop
		fmt.Println("\nshutting down order-service...")
		conn.Close()
		os.Exit(0)
	}()

	fmt.Println("order-service started on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func handleCreateOrder(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Item          string  `json:"item"`
		Amount        float64 `json:"amount"`
		CustomerEmail string  `json:"customer_email"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	// create order (just in memory, no database)
	order := Order{
		ID:            1, // simple id for demo
		Item:          req.Item,
		Amount:        req.Amount,
		CustomerEmail: req.CustomerEmail,
		Status:        "created",
	}

	fmt.Printf("[Order] Created order #%d for %s\n", order.ID, order.Item)

	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(order)
}
