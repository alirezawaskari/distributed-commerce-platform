package domain

import "time"

type Status string

const (
	StatusActive    Status = "active"
	StatusSuspended Status = "suspended"
)

type User struct {
	ID        string    `json:"id"`
	Email     string    `json:"email"`
	FullName  string    `json:"full_name"`
	Status    Status    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type CreateUserInput struct {
	Email    string `json:"email"`
	FullName string `json:"full_name"`
}

// UserCreatedEvent is published to the "user.created" routing key after a
// user is durably persisted, so downstream services (order-service, for
// read-model purposes; notification-service, for a welcome message) learn
// about the new user asynchronously and eventually consistently.
type UserCreatedEvent struct {
	UserID   string `json:"user_id"`
	Email    string `json:"email"`
	FullName string `json:"full_name"`
}
