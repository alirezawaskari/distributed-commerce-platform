package grpcapi

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/genproto/userpb"
	"github.com/alirezawaskari/distributed-commerce-platform/services/user-service/internal/repository"
)

// Server implements userpb.UserServiceServer. This is the platform's single
// synchronous inter-service call: order-service needs an authoritative
// answer to "does this user exist and are they active" before it opens a
// transaction, which an eventually-consistent read model can't give it.
type Server struct {
	userpb.UnimplementedUserServiceServer
	repo *repository.UserRepository
}

func NewServer(repo *repository.UserRepository) *Server {
	return &Server{repo: repo}
}

func (s *Server) GetUser(ctx context.Context, req *userpb.GetUserRequest) (*userpb.GetUserResponse, error) {
	u, err := s.repo.Get(ctx, req.GetUserId())
	if errors.Is(err, repository.ErrNotFound) {
		return nil, status.Error(codes.NotFound, "user not found")
	}
	if err != nil {
		return nil, status.Error(codes.Internal, "lookup failed")
	}
	return &userpb.GetUserResponse{
		UserId:   u.ID,
		Email:    u.Email,
		FullName: u.FullName,
		Status:   string(u.Status),
	}, nil
}
