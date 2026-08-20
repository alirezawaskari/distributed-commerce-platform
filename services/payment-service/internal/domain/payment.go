package domain

type Status string

const (
	StatusSucceeded Status = "succeeded"
	StatusFailed    Status = "failed"
)

// OrderCreatedEvent mirrors order-service's outbox payload -- payment-service
// only needs a subset of the fields, but keeps its own copy of the type
// deliberately: services never import each other's domain packages, only
// the wire shape they've agreed on.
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
