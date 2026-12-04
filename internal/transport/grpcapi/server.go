// Package grpcapi exposes the service over gRPC (HTTP/2 + Protobuf).
// This is the hop "API GW / LB -> Image Metadata Service" in the diagram.
package grpcapi

import (
	"context"
	"errors"
	"strconv"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/ybray-almat/imagehost/gen/imagemeta/v1"
	"github.com/ybray-almat/imagehost/internal/domain"
	"github.com/ybray-almat/imagehost/internal/resilience"
	"github.com/ybray-almat/imagehost/internal/service"
)

type Server struct {
	pb.UnimplementedImageMetadataServiceServer
	Svc *service.Service
}

func Register(s *grpc.Server, svc *service.Service) {
	pb.RegisterImageMetadataServiceServer(s, &Server{Svc: svc})
}

func mdValue(ctx context.Context, k string) string {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if v := md.Get(k); len(v) > 0 {
			return v[0]
		}
	}
	return ""
}

// userID comes from the API GW after authentication (x-user-id).
func userID(ctx context.Context) int64 {
	id, _ := strconv.ParseInt(mdValue(ctx, "x-user-id"), 10, 64)
	return id
}

// ToStatus maps domain errors to gRPC codes. The code decides retryability on the client.
func ToStatus(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, domain.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, domain.ErrInvalidArgument), errors.Is(err, domain.ErrIdemRequired):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, domain.ErrIdemMismatch):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, domain.ErrPermission):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, domain.ErrVersionMismatch):
		return status.Error(codes.FailedPrecondition, err.Error()) // HTTP 412
	case errors.Is(err, domain.ErrBadState):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, domain.ErrUnavailable):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, domain.ErrOverloaded):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Unavailable, "internal: "+err.Error()) // DB/network blips are retryable
}

var statusToPB = map[domain.Status]pb.ImageStatus{
	domain.StatusPending: pb.ImageStatus_IMAGE_STATUS_PENDING, domain.StatusProcessing: pb.ImageStatus_IMAGE_STATUS_PROCESSING,
	domain.StatusReady: pb.ImageStatus_IMAGE_STATUS_READY, domain.StatusFailed: pb.ImageStatus_IMAGE_STATUS_FAILED,
	domain.StatusDeleted: pb.ImageStatus_IMAGE_STATUS_DELETED, domain.StatusExpired: pb.ImageStatus_IMAGE_STATUS_EXPIRED,
}

var privacyToPB = map[domain.Privacy]pb.Privacy{
	domain.PrivacyPublic: pb.Privacy_PRIVACY_PUBLIC, domain.PrivacyUnlisted: pb.Privacy_PRIVACY_UNLISTED,
	domain.PrivacyPrivate: pb.Privacy_PRIVACY_PRIVATE,
}

func privacyFromPB(p pb.Privacy) domain.Privacy {
	for k, v := range privacyToPB {
		if v == p {
			return k
		}
	}
	return ""
}

func (s *Server) toPB(i *domain.Image) *pb.Image {
	out := &pb.Image{
		ImageId: i.ImageID, PublicId: i.PublicID, OwnerId: i.OwnerID, AlbumId: i.AlbumID,
		Status: statusToPB[i.Status], Privacy: privacyToPB[i.Privacy],
		Title: i.Title, Description: i.Description, Tags: i.Tags,
		SizeBytes: i.SizeBytes, Width: i.Width, Height: i.Height, Sha256: i.SHA256,
		ContentType: i.ContentType, Version: i.Version, CreatedAt: timestamppb.New(i.CreatedAt),
		ViewCount: i.ViewCount, ShareUrl: s.Svc.ShareURL(i),
	}
	for _, v := range i.Variants {
		out.Variants = append(out.Variants, &pb.Variant{Name: v.Name, Url: v.URL, Width: v.Width, Height: v.Height})
	}
	return out
}

func (s *Server) CreateImage(ctx context.Context, r *pb.CreateImageRequest) (*pb.CreateImageResponse, error) {
	res, err := s.Svc.Create(ctx, userID(ctx), mdValue(ctx, resilience.IdempotencyKeyMD), service.CreateInput{
		Title: r.Title, Description: r.Description, Tags: r.Tags, Privacy: privacyFromPB(r.Privacy),
		AlbumID: r.AlbumId, ContentType: r.ContentType, SizeBytes: r.SizeBytes, SHA256: r.Sha256,
	})
	if err != nil {
		return nil, ToStatus(err)
	}
	if res.Replayed {
		_ = grpc.SetHeader(ctx, metadata.Pairs("idempotent-replayed", "true"))
	}
	return &pb.CreateImageResponse{
		ImageId: res.Image.ImageID, PublicId: res.Image.PublicID, UploadUrl: res.UploadURL,
		UploadExpiresAt: timestamppb.New(res.ExpiresAt), ShareUrl: res.ShareURL,
	}, nil
}

func (s *Server) CompleteUpload(ctx context.Context, r *pb.CompleteUploadRequest) (*pb.CompleteUploadResponse, error) {
	st, err := s.Svc.Complete(ctx, userID(ctx), r.ImageId)
	if err != nil {
		return nil, ToStatus(err)
	}
	return &pb.CompleteUploadResponse{Status: statusToPB[st]}, nil
}

func (s *Server) GetImage(ctx context.Context, r *pb.GetImageRequest) (*pb.Image, error) {
	img, err := s.Svc.Get(ctx, userID(ctx), r.ImageId)
	if err != nil {
		return nil, ToStatus(err)
	}
	return s.toPB(img), nil
}

func (s *Server) UpdateImage(ctx context.Context, r *pb.UpdateImageRequest) (*pb.Image, error) {
	var p domain.Patch
	p.Title, p.Description, p.AlbumID = r.Title, r.Description, r.AlbumId
	if r.Privacy != nil {
		pr := privacyFromPB(*r.Privacy)
		p.Privacy = &pr
	}
	if r.Tags != nil {
		t := r.Tags.Values
		if t == nil {
			t = []string{}
		}
		p.Tags = &t
	}
	img, err := s.Svc.Update(ctx, userID(ctx), r.ImageId, p, r.ExpectedVersion, mdValue(ctx, resilience.IdempotencyKeyMD))
	if err != nil {
		return nil, ToStatus(err)
	}
	return s.toPB(img), nil
}

func (s *Server) DeleteImage(ctx context.Context, r *pb.DeleteImageRequest) (*pb.DeleteImageResponse, error) {
	if err := s.Svc.Delete(ctx, userID(ctx), r.ImageId); err != nil {
		return nil, ToStatus(err)
	}
	return &pb.DeleteImageResponse{}, nil
}

func (s *Server) list(imgs []*domain.Image, next string) *pb.ListImagesResponse {
	out := &pb.ListImagesResponse{NextCursor: next, Images: make([]*pb.Image, 0, len(imgs))}
	for _, i := range imgs {
		out.Images = append(out.Images, s.toPB(i))
	}
	return out
}

func (s *Server) ListUserImages(ctx context.Context, r *pb.ListUserImagesRequest) (*pb.ListImagesResponse, error) {
	imgs, next, err := s.Svc.ListUser(ctx, userID(ctx), r.UserId, r.Cursor, r.PageSize)
	if err != nil {
		return nil, ToStatus(err)
	}
	return s.list(imgs, next), nil
}

func (s *Server) ListTagImages(ctx context.Context, r *pb.ListTagImagesRequest) (*pb.ListImagesResponse, error) {
	imgs, next, err := s.Svc.ListTag(ctx, r.Tag, r.Cursor, r.PageSize)
	if err != nil {
		return nil, ToStatus(err)
	}
	return s.list(imgs, next), nil
}
