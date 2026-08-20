package domain

import "time"

type Status string

const (
	StatusPendingPayment Status = "pending_payment"
	StatusConfirmed      Status = "confirmed"
	StatusCancelled      Status = "cancelled"
)

type Item struct {
	SKU      string  `json:"sku"`
	Quantity int     `json:"quantity"`
	Price    float64 `json:"price"`
}

type Order struct {
	ID        string    `json:"id"`
	UserID    string    `json:"user_id"`
	Items     []Item    `json:"items"`
	Total     float64   `json:"total_amount"`
	Status    Status    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type CreateOrderInput struct {
	UserID         string `json:"user_id"`
	Items          []Item `json:"items"`
	IdempotencyKey string `json:"-"`
}

// OrderCreatedEvent is the outbox payload published once an order is durably
// committed. payment-service reacts to it to begin payment processing.
type OrderCreatedEvent struct {
	OrderID string  `json:"order_id"`
	UserID  string  `json:"user_id"`
	Total   float64 `json:"total_amount"`
}

// OrderConfirmedEvent / OrderCancelledEvent are emitted after order-service
// applies a saga command (order.confirm / order.cancel) issued by
// event-processor, so notification-service can tell the customer the
// outcome without polling anything.
type OrderConfirmedEvent struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
}

type OrderCancelledEvent struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Reason  string `json:"reason"`
}
