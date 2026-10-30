// Package store is the PostgreSQL side of the diagram (primary + sync standby + read replica).
package store

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/ybray-almat/imagehost/internal/domain"
)

type Store interface {
	// CreateImage inserts the PENDING row. If idem is set, the key is recorded in the
	// same transaction; a repeated key returns the original image and replayed=true.
	CreateImage(ctx context.Context, img *domain.Image, idem *domain.IdemKey) (out *domain.Image, replayed bool, err error)
	GetImage(ctx context.Context, id int64) (*domain.Image, error)
	UpdateImage(ctx context.Context, id, owner int64, p domain.Patch, expectedVersion int64, idem *domain.IdemKey) (*domain.Image, bool, error)
	// MarkProcessing: PENDING -> PROCESSING. Naturally idempotent: PROCESSING/READY return as-is.
	MarkProcessing(ctx context.Context, id, owner int64) (*domain.Image, error)
	MarkReady(ctx context.Context, id int64, w, h int32, variants []domain.Variant) error
	// DeleteImage is a soft delete; deleting twice is a no-op (idempotent).
	DeleteImage(ctx context.Context, id, owner int64) error
	ListByOwner(ctx context.Context, owner int64, includePrivate bool, after *domain.Cursor, limit int) ([]*domain.Image, error)
	ListByTag(ctx context.Context, tag string, after *domain.Cursor, limit int) ([]*domain.Image, error)
	AddViews(ctx context.Context, deltas map[int64]int64) error
	Close()
}

func EncodeCursor(img *domain.Image) string {
	if img == nil {
		return ""
	}
	b := make([]byte, 16)
	binary.BigEndian.PutUint64(b[0:], uint64(img.CreatedAt.UnixMicro()))
	binary.BigEndian.PutUint64(b[8:], uint64(img.ImageID))
	return base64.RawURLEncoding.EncodeToString(b)
}

func DecodeCursor(s string) (*domain.Cursor, error) {
	if s == "" {
		return nil, nil
	}
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(b) != 16 {
		return nil, fmt.Errorf("%w: bad cursor", domain.ErrInvalidArgument)
	}
	return &domain.Cursor{
		CreatedAt: time.UnixMicro(int64(binary.BigEndian.Uint64(b[0:]))),
		ImageID:   int64(binary.BigEndian.Uint64(b[8:])),
	}, nil
}
