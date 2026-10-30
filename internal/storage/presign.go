// Package storage builds S3 pre-signed upload URLs and CDN variant URLs.
// Bytes never pass through the API (SIS #1 NFR 7): the client PUTs straight to S3.
package storage

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"time"
)

type Presigner interface {
	PresignPut(key, contentType string, size int64, ttl time.Duration) (string, time.Time)
	CDNURL(key, variant string) string
	ShareURL(publicID string) string
}

// HMACPresigner mimics an S3 SigV4 pre-signed PUT (same shape: expiry + signature
// bound to key, content-type and length). In production swap for aws-sdk-go-v2
// s3.PresignClient — the interface stays the same.
type HMACPresigner struct {
	Endpoint, Bucket, CDN, ShareBase string
	Secret                           []byte
	Now                              func() time.Time
}

func (p *HMACPresigner) PresignPut(key, contentType string, size int64, ttl time.Duration) (string, time.Time) {
	now := time.Now
	if p.Now != nil {
		now = p.Now
	}
	exp := now().Add(ttl).UTC()
	mac := hmac.New(sha256.New, p.Secret)
	fmt.Fprintf(mac, "PUT\n%s/%s\n%s\n%d\n%d", p.Bucket, key, contentType, size, exp.Unix())
	q := url.Values{
		"X-Amz-Expires":       {fmt.Sprint(int(ttl.Seconds()))},
		"X-Amz-Date":          {exp.Add(-ttl).Format("20060102T150405Z")},
		"X-Amz-Signature":     {hex.EncodeToString(mac.Sum(nil))},
		"X-Content-Length":    {fmt.Sprint(size)},
		"X-Amz-SignedHeaders": {"content-type;host"},
	}
	return fmt.Sprintf("%s/%s/%s?%s", p.Endpoint, p.Bucket, key, q.Encode()), exp
}

func (p *HMACPresigner) CDNURL(key, variant string) string {
	return fmt.Sprintf("%s/%s/%s.webp", p.CDN, key, variant)
}

func (p *HMACPresigner) ShareURL(publicID string) string {
	return p.ShareBase + "/i/" + publicID
}
