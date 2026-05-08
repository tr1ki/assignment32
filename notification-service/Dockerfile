FROM golang:1.21-alpine
WORKDIR /app
COPY . .
RUN go build -o notification-service .
CMD ["./notification-service"]
