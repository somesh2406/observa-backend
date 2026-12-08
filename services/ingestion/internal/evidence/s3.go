// Package evidence stores immutable, byte-for-byte copies of accepted source events.
// It intentionally uses the S3 REST API directly so the ingestion binary does not
// need a heavyweight SDK dependency.
package evidence

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type Reference struct {
	Bucket      string
	Key         string
	VersionID   string
	SHA256      string
	ContentType string
	Size        int64
}

type Store interface {
	Put(context.Context, string, string, string, []byte) (Reference, error)
	Ready(context.Context) error
	Close()
}

type Options struct {
	Endpoint  string
	Region    string
	Bucket    string
	AccessKey string
	SecretKey string
	Timeout   time.Duration
	Client    *http.Client
	Now       func() time.Time
}

type S3 struct {
	endpoint                             *url.URL
	region, bucket, accessKey, secretKey string
	client                               *http.Client
	now                                  func() time.Time
}

func NewS3(o Options) (*S3, error) {
	endpoint, err := url.Parse(strings.TrimRight(strings.TrimSpace(o.Endpoint), "/"))
	if err != nil || endpoint == nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.Host == "" {
		return nil, fmt.Errorf("evidence endpoint must be an absolute http(s) URL")
	}
	if endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return nil, fmt.Errorf("evidence endpoint must not contain userinfo, query, or fragment")
	}
	if strings.TrimSpace(o.Region) == "" || strings.TrimSpace(o.Bucket) == "" || strings.TrimSpace(o.AccessKey) == "" || strings.TrimSpace(o.SecretKey) == "" {
		return nil, fmt.Errorf("evidence region, bucket, access key, and secret key are required")
	}
	client := o.Client
	if client == nil {
		timeout := o.Timeout
		if timeout <= 0 {
			timeout = 5 * time.Second
		}
		client = &http.Client{Timeout: timeout}
	}
	now := o.Now
	if now == nil {
		now = time.Now
	}
	return &S3{endpoint: endpoint, region: o.Region, bucket: o.Bucket, accessKey: o.AccessKey, secretKey: o.SecretKey, client: client, now: now}, nil
}

// Put writes a unique object for each ingestion attempt. It never overwrites an
// existing key; the ingestion ID is generated server-side and is part of the key.
func (s *S3) Put(ctx context.Context, tenantID, sourceID, ingestionID string, body []byte) (Reference, error) {
	if len(body) == 0 {
		return Reference{}, fmt.Errorf("raw evidence body must not be empty")
	}
	date := s.now().UTC()
	key := fmt.Sprintf("v1/%s/%s/%s/%s.json", hashSegment(tenantID), hashSegment(sourceID), date.Format("2006/01/02"), hashSegment(ingestionID))
	digest := sha256.Sum256(body)
	hash := hex.EncodeToString(digest[:])
	headers, _, err := s.request(ctx, http.MethodPut, key, "", body, "application/cloudevents+json", hash)
	if err != nil {
		return Reference{}, fmt.Errorf("put raw evidence object: %w", err)
	}
	versionID := headers.Get("x-amz-version-id")
	if versionID == "" {
		return Reference{}, fmt.Errorf("raw evidence bucket did not return an object version ID; verify bucket versioning is enabled")
	}
	return Reference{Bucket: s.bucket, Key: key, VersionID: versionID, SHA256: hash, ContentType: "application/cloudevents+json", Size: int64(len(body))}, nil
}

func (s *S3) Ready(ctx context.Context) error {
	if _, _, err := s.request(ctx, http.MethodHead, "", "", nil, "", emptySHA256()); err != nil {
		return fmt.Errorf("raw evidence bucket is unavailable: %w", err)
	}
	_, lockBody, err := s.request(ctx, http.MethodGet, "", "object-lock=", nil, "", emptySHA256())
	if err != nil {
		return fmt.Errorf("read raw evidence Object Lock configuration: %w", err)
	}
	var lock struct {
		Enabled string `xml:"ObjectLockEnabled"`
		Rule    *struct {
			DefaultRetention *struct {
				Mode  string `xml:"Mode"`
				Days  int    `xml:"Days"`
				Years int    `xml:"Years"`
			} `xml:"DefaultRetention"`
		} `xml:"Rule"`
	}
	if err := xml.Unmarshal(lockBody, &lock); err != nil {
		return fmt.Errorf("decode raw evidence Object Lock configuration: %w", err)
	}
	if lock.Enabled != "Enabled" || lock.Rule == nil || lock.Rule.DefaultRetention == nil || lock.Rule.DefaultRetention.Mode != "COMPLIANCE" || (lock.Rule.DefaultRetention.Days <= 0 && lock.Rule.DefaultRetention.Years <= 0) {
		return fmt.Errorf("raw evidence bucket must have a positive default COMPLIANCE Object Lock retention")
	}
	_, versioningBody, err := s.request(ctx, http.MethodGet, "", "versioning=", nil, "", emptySHA256())
	if err != nil {
		return fmt.Errorf("read raw evidence bucket versioning: %w", err)
	}
	var versioning struct {
		Status string `xml:"Status"`
	}
	if err := xml.Unmarshal(versioningBody, &versioning); err != nil {
		return fmt.Errorf("decode raw evidence bucket versioning: %w", err)
	}
	if versioning.Status != "Enabled" {
		return fmt.Errorf("raw evidence bucket versioning must be Enabled")
	}
	return nil
}

func (s *S3) Close() {}

func (s *S3) request(ctx context.Context, method, key, query string, body []byte, contentType, payloadHash string) (http.Header, []byte, error) {
	path := strings.TrimRight(s.endpoint.EscapedPath(), "/") + "/" + url.PathEscape(s.bucket)
	if key != "" {
		path += "/" + escapeObjectKey(key)
	}
	u := *s.endpoint
	u.RawPath = path
	decoded, err := url.PathUnescape(path)
	if err != nil {
		return nil, nil, err
	}
	u.Path = decoded
	u.RawQuery = query
	req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(body))
	if err != nil {
		return nil, nil, err
	}
	now := s.now().UTC()
	amzDate := now.Format("20060102T150405Z")
	date := now.Format("20060102")
	req.Header.Set("x-amz-content-sha256", payloadHash)
	req.Header.Set("x-amz-date", amzDate)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	canonicalHeaders := "host:" + req.URL.Host + "\n" + "x-amz-content-sha256:" + payloadHash + "\n" + "x-amz-date:" + amzDate + "\n"
	signedHeaders := "host;x-amz-content-sha256;x-amz-date"
	if contentType != "" {
		canonicalHeaders = "content-type:" + contentType + "\n" + canonicalHeaders
		signedHeaders = "content-type;" + signedHeaders
	}
	canonicalRequest := method + "\n" + req.URL.EscapedPath() + "\n" + req.URL.RawQuery + "\n" + canonicalHeaders + "\n" + signedHeaders + "\n" + payloadHash
	scope := date + "/" + s.region + "/s3/aws4_request"
	toSign := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + hashHex([]byte(canonicalRequest))
	kDate := hmacSHA([]byte("AWS4"+s.secretKey), date)
	kRegion := hmacSHA(kDate, s.region)
	kService := hmacSHA(kRegion, "s3")
	kSigning := hmacSHA(kService, "aws4_request")
	signature := hex.EncodeToString(hmacSHA(kSigning, toSign))
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+s.accessKey+"/"+scope+", SignedHeaders="+signedHeaders+", Signature="+signature)
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		responseBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, nil, fmt.Errorf("S3 %s returned %s: %s", method, resp.Status, strings.TrimSpace(string(responseBody)))
	}
	responseBody, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, nil, fmt.Errorf("read S3 %s response: %w", method, err)
	}
	return resp.Header.Clone(), responseBody, nil
}

func hashSegment(value string) string { return hashHex([]byte(value)) }
func escapeObjectKey(key string) string {
	parts := strings.Split(key, "/")
	for i := range parts {
		parts[i] = url.PathEscape(parts[i])
	}
	return strings.Join(parts, "/")
}
func emptySHA256() string     { return hashHex(nil) }
func hashHex(b []byte) string { sum := sha256.Sum256(b); return hex.EncodeToString(sum[:]) }
func hmacSHA(key []byte, value string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(value))
	return mac.Sum(nil)
}
