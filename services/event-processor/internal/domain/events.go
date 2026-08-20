package domain

// Wire shapes agreed with order-service and payment-service. Event-processor
// only reads events; it never imports another service's domain package.
type OrderCreatedEvent struct {
	OrderID string  `json:"order_id"`
	UserID  string  `json:"user_id"`
	Total   float64 `json:"total_amount"`
}

type PaymentSucceededEvent struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
}

type PaymentFailedEvent struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Reason  string `json:"reason"`
}

// Saga states for the order_journey projection.
const (
	SagaAwaitingPayment = "awaiting_payment"
	SagaCompleted       = "completed"
	SagaCompensated     = "compensated"
)
