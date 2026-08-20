// Package sender stands in for a real email/SMS/push provider. In a
// portfolio-scale system standing up SES or Twilio isn't the point; what
// matters is that the send is the last step of an idempotent, at-least-once
// consumer, which is exactly as true for a logged fake send as a real one.
package sender

import (
	"context"
	"log/slog"
)

type Sender struct {
	logger *slog.Logger
}

func New(logger *slog.Logger) *Sender {
	return &Sender{logger: logger}
}

func (s *Sender) Send(ctx context.Context, userID, kind string, payload map[string]any) error {
	s.logger.Info("notification sent", "user_id", userID, "kind", kind, "payload", payload)
	return nil
}
