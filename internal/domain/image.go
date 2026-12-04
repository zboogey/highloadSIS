// Package domain holds the transport-independent model from the SIS #1 Entity Model.
package domain

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math/big"
	"time"
)

type Status string

const (
	StatusPending    Status = "PENDING"
	StatusProcessing Status = "PROCESSING"
	StatusReady      Status = "READY"
	StatusFailed     Status = "FAILED"
	StatusDeleted    Status = "DELETED"
	StatusExpired    Status = "EXPIRED"
)

type Privacy string

const (
	PrivacyPublic   Privacy = "PUBLIC"
	PrivacyUnlisted Privacy = "UNLISTED"
	PrivacyPrivate  Privacy = "PRIVATE"
)

type Variant struct {
	Name   string `json:"name"`
	URL    string `json:"url"`
	Width  int32  `json:"width"`
	Height int32  `json:"height"`
}

// Image is one row of the `images` table (~1 KB/row, see SIS #1).
type Image struct {
	ImageID     int64     `json:"image_id"`
	PublicID    string    `json:"public_id"`
	OwnerID     int64     `json:"owner_id"`
	AlbumID     int64     `json:"album_id,omitempty"`
	Status      Status    `json:"status"`
	Privacy     Privacy   `json:"privacy"`
	Title       string    `json:"title"`
	Description string    `json:"description"`
	Tags        []string  `json:"tags"`
	SizeBytes   int64     `json:"size_bytes"`
	Width       int32     `json:"width"`
	Height      int32     `json:"height"`
	SHA256      []byte    `json:"sha256,omitempty"`
	ContentType string    `json:"content_type"`
	StorageKey  string    `json:"storage_key"`
	Variants    []Variant `json:"variants"`
	Version     int64     `json:"version"`
	CreatedAt   time.Time `json:"created_at"`
	ViewCount   int64     `json:"view_count"`
}

// VisibleTo implements the read-side privacy rule:
// owner sees everything except DELETED; others see only READY and non-PRIVATE.
func (i *Image) VisibleTo(viewer int64) bool {
	if i.Status == StatusDeleted || i.Status == StatusExpired {
		return false
	}
	if viewer == i.OwnerID {
		return true
	}
	return i.Status == StatusReady && i.Privacy != PrivacyPrivate
}

// Patch is a partial update (PATCH /v1/images/{id}); nil = field not sent.
type Patch struct {
	Title       *string
	Description *string
	Privacy     *Privacy
	AlbumID     *int64
	Tags        *[]string
}

// IdemKey travels with a mutating request so the store can apply it
// in the same DB transaction as the write (exactly-once effect).
type IdemKey struct {
	OwnerID     int64
	Key         string
	Method      string
	RequestHash []byte
}

// Cursor for keyset pagination: (created_at, image_id) DESC.
type Cursor struct {
	CreatedAt time.Time
	ImageID   int64
}

var (
	ErrNotFound        = errors.New("not found")
	ErrInvalidArgument = errors.New("invalid argument")
	ErrPermission      = errors.New("permission denied")
	ErrVersionMismatch = errors.New("version mismatch (If-Match failed)")
	ErrBadState        = errors.New("operation not allowed in current status")
	ErrIdemMismatch    = errors.New("idempotency key reused with a different request")
	ErrIdemRequired    = errors.New("idempotency-key is required")
	ErrUnavailable     = errors.New("dependency unavailable")
	ErrOverloaded      = errors.New("overloaded, retry later")
)

const base62 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

// NewPublicID returns a random 10-char base62 id (62^10 ≈ 8e17, no enumeration).
func NewPublicID() string {
	b := make([]byte, 10)
	max := big.NewInt(int64(len(base62)))
	for i := range b {
		n, _ := rand.Int(rand.Reader, max)
		b[i] = base62[n.Int64()]
	}
	return string(b)
}

// HashRequest fingerprints a request body for idempotency-key reuse checks.
func HashRequest(parts ...[]byte) []byte {
	h := sha256.New()
	for _, p := range parts {
		h.Write(p)
		h.Write([]byte{0})
	}
	return h.Sum(nil)
}

func ShortHex(b []byte) string {
	if len(b) > 6 {
		b = b[:6]
	}
	return hex.EncodeToString(b)
}
