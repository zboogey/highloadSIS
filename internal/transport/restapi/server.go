// Package restapi is the REST/JSON BASELINE: the same service exposed exactly like the
// SIS #1 API model (HTTP/1.1 + JSON), used to measure gRPC against.
package restapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ybray-almat/imagehost/internal/domain"
	"github.com/ybray-almat/imagehost/internal/service"
)

type Server struct {
	Svc                    *service.Service
	DefTimeout, MaxTimeout time.Duration
	MinTimeout             time.Duration
}

// ImageJSON is the wire shape (snake_case, same fields as pb.Image).
type ImageJSON struct {
	ImageID     int64            `json:"image_id"`
	PublicID    string           `json:"public_id"`
	OwnerID     int64            `json:"owner_id"`
	AlbumID     int64            `json:"album_id,omitempty"`
	Status      domain.Status    `json:"status"`
	Privacy     domain.Privacy   `json:"privacy"`
	Title       string           `json:"title"`
	Description string           `json:"description"`
	Tags        []string         `json:"tags"`
	SizeBytes   int64            `json:"size_bytes"`
	Width       int32            `json:"width"`
	Height      int32            `json:"height"`
	SHA256      []byte           `json:"sha256,omitempty"`
	ContentType string           `json:"content_type"`
	Variants    []domain.Variant `json:"variants"`
	Version     int64            `json:"version"`
	CreatedAt   time.Time        `json:"created_at"`
	ViewCount   int64            `json:"view_count"`
	ShareURL    string           `json:"share_url"`
}

type CreateResponse struct {
	ImageID         int64     `json:"image_id"`
	PublicID        string    `json:"public_id"`
	UploadURL       string    `json:"upload_url"`
	UploadExpiresAt time.Time `json:"upload_expires_at"`
	ShareURL        string    `json:"share_url"`
}

type ListResponse struct {
	Images     []ImageJSON `json:"images"`
	NextCursor string      `json:"next_cursor,omitempty"`
}

type PatchRequest struct {
	Title       *string         `json:"title"`
	Description *string         `json:"description"`
	Privacy     *domain.Privacy `json:"privacy"`
	AlbumID     *int64          `json:"album_id"`
	Tags        *[]string       `json:"tags"`
}

func (s *Server) toJSON(i *domain.Image) ImageJSON {
	return ImageJSON{
		ImageID: i.ImageID, PublicID: i.PublicID, OwnerID: i.OwnerID, AlbumID: i.AlbumID,
		Status: i.Status, Privacy: i.Privacy, Title: i.Title, Description: i.Description, Tags: i.Tags,
		SizeBytes: i.SizeBytes, Width: i.Width, Height: i.Height, SHA256: i.SHA256,
		ContentType: i.ContentType, Variants: i.Variants, Version: i.Version, CreatedAt: i.CreatedAt,
		ViewCount: i.ViewCount, ShareURL: s.Svc.ShareURL(i),
	}
}

func (s *Server) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("POST /v1/images", s.create)
	m.HandleFunc("POST /v1/images/{id}/complete", s.complete)
	m.HandleFunc("GET /v1/images/{id}", s.get)
	m.HandleFunc("PATCH /v1/images/{id}", s.patch)
	m.HandleFunc("DELETE /v1/images/{id}", s.delete)
	m.HandleFunc("GET /v1/users/{id}/images", s.listUser)
	m.HandleFunc("GET /v1/tags/{tag}/images", s.listTag)
	m.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	return s.deadline(m)
}

// deadline mirrors resilience.UnaryServerDeadline: honour X-Request-Timeout, cap it, fail fast.
func (s *Server) deadline(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		d := s.DefTimeout
		if v, err := strconv.Atoi(r.Header.Get("X-Request-Timeout")); err == nil {
			d = time.Duration(v) * time.Millisecond
		}
		if d > s.MaxTimeout {
			d = s.MaxTimeout
		}
		if d < s.MinTimeout {
			writeErr(w, context.DeadlineExceeded)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), d)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func userID(r *http.Request) int64 {
	id, _ := strconv.ParseInt(r.Header.Get("X-User-Id"), 10, 64)
	return id
}

func pathID(r *http.Request) (int64, error) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: id", domain.ErrInvalidArgument)
	}
	return id, nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func HTTPStatus(err error) int {
	switch {
	case errors.Is(err, domain.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, domain.ErrInvalidArgument), errors.Is(err, domain.ErrIdemRequired):
		return http.StatusBadRequest
	case errors.Is(err, domain.ErrIdemMismatch):
		return http.StatusUnprocessableEntity
	case errors.Is(err, domain.ErrPermission):
		return http.StatusForbidden
	case errors.Is(err, domain.ErrVersionMismatch):
		return http.StatusPreconditionFailed
	case errors.Is(err, domain.ErrBadState):
		return http.StatusConflict
	case errors.Is(err, domain.ErrOverloaded):
		return http.StatusTooManyRequests
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout
	}
	return http.StatusServiceUnavailable
}

func writeErr(w http.ResponseWriter, err error) {
	code := HTTPStatus(err)
	if code == http.StatusTooManyRequests || code == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "1")
	}
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

func (s *Server) create(w http.ResponseWriter, r *http.Request) {
	var in service.CreateInput
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&in); err != nil {
		writeErr(w, fmt.Errorf("%w: body", domain.ErrInvalidArgument))
		return
	}
	res, err := s.Svc.Create(r.Context(), userID(r), r.Header.Get("Idempotency-Key"), in)
	if err != nil {
		writeErr(w, err)
		return
	}
	code := http.StatusCreated
	if res.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
		code = http.StatusOK
	}
	writeJSON(w, code, CreateResponse{res.Image.ImageID, res.Image.PublicID, res.UploadURL, res.ExpiresAt, res.ShareURL})
}

func (s *Server) complete(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err == nil {
		var st domain.Status
		if st, err = s.Svc.Complete(r.Context(), userID(r), id); err == nil {
			writeJSON(w, http.StatusAccepted, map[string]domain.Status{"status": st})
			return
		}
	}
	writeErr(w, err)
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, err)
		return
	}
	img, err := s.Svc.Get(r.Context(), userID(r), id)
	if err != nil {
		writeErr(w, err)
		return
	}
	w.Header().Set("ETag", strconv.Quote(strconv.FormatInt(img.Version, 10)))
	writeJSON(w, http.StatusOK, s.toJSON(img))
}

func (s *Server) patch(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		writeErr(w, err)
		return
	}
	var p PatchRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&p); err != nil {
		writeErr(w, fmt.Errorf("%w: body", domain.ErrInvalidArgument))
		return
	}
	var expected int64
	if v := strings.Trim(r.Header.Get("If-Match"), `"W/`); v != "" {
		if expected, err = strconv.ParseInt(v, 10, 64); err != nil {
			writeErr(w, fmt.Errorf("%w: If-Match", domain.ErrInvalidArgument))
			return
		}
	}
	img, err := s.Svc.Update(r.Context(), userID(r), id,
		domain.Patch{Title: p.Title, Description: p.Description, Privacy: p.Privacy, AlbumID: p.AlbumID, Tags: p.Tags},
		expected, r.Header.Get("Idempotency-Key"))
	if err != nil {
		writeErr(w, err)
		return
	}
	w.Header().Set("ETag", strconv.Quote(strconv.FormatInt(img.Version, 10)))
	writeJSON(w, http.StatusOK, s.toJSON(img))
}

func (s *Server) delete(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err == nil {
		if err = s.Svc.Delete(r.Context(), userID(r), id); err == nil {
			w.WriteHeader(http.StatusNoContent)
			return
		}
	}
	writeErr(w, err)
}

func (s *Server) writeList(w http.ResponseWriter, imgs []*domain.Image, next string, err error) {
	if err != nil {
		writeErr(w, err)
		return
	}
	out := ListResponse{Images: make([]ImageJSON, 0, len(imgs)), NextCursor: next}
	for _, i := range imgs {
		out.Images = append(out.Images, s.toJSON(i))
	}
	writeJSON(w, http.StatusOK, out)
}

func size(r *http.Request) int32 {
	n, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	return int32(n)
}

func (s *Server) listUser(w http.ResponseWriter, r *http.Request) {
	uid, err := pathID(r)
	if err != nil {
		writeErr(w, err)
		return
	}
	imgs, next, err := s.Svc.ListUser(r.Context(), userID(r), uid, r.URL.Query().Get("cursor"), size(r))
	s.writeList(w, imgs, next, err)
}

func (s *Server) listTag(w http.ResponseWriter, r *http.Request) {
	imgs, next, err := s.Svc.ListTag(r.Context(), r.PathValue("tag"), r.URL.Query().Get("cursor"), size(r))
	s.writeList(w, imgs, next, err)
}
