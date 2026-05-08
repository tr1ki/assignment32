package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	amqp "github.com/rabbitmq/amqp091-go"
)

type PaymentRequest struct {
	OrderID       int     `json:"order_id"`
	Amount        float64 `json:"amount"`
	CustomerEmail string  `json:"customer_email"`
}

type PaymentEvent struct {
	ID            string  `json:"id"`
	OrderID       int     `json:"order_id"`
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

	// declare durable queue (same as in notification-service)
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

	// http handler for payments
	http.HandleFunc("/pay", handlePay)

	// graceful shutdown
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-stop
		fmt.Println("\nshutting down payment-service...")
		conn.Close()
		os.Exit(0)
	}()

	fmt.Println("payment-service started on :8081")
	log.Fatal(http.ListenAndServe(":8081", nil))
}

func handlePay(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}

	var req PaymentRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	// create payment event
	event := PaymentEvent{
		ID:            fmt.Sprintf("msg-%d", rand.Int63()),
		OrderID:       req.OrderID,
		Amount:        req.Amount,
		CustomerEmail: req.CustomerEmail,
		Status:        "completed",
	}

	// send event to rabbitmq
	body, _ := json.Marshal(event)
	err := ch.Publish(
		"",                  // exchange
		"payment.completed", // routing key
		false,               // mandatory
		false,               // immediate
		amqp.Publishing{
			ContentType: "application/json",
			Body:        body,
		},
	)
	if err != nil {
		http.Error(w, "failed to publish", http.StatusInternalServerError)
		return
	}

	fmt.Printf("[Payment] Processed payment for Order #%d, Amount: $%.2f\n", event.OrderID, event.Amount)

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(event)
}
