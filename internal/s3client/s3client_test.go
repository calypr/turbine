package s3client

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/calypr/turbine/config"
)

// fakeS3 is a minimal in-memory S3 endpoint sufficient to exercise the
// aws-sdk-go-v2 client the way s3client uses it: HeadBucket, CreateBucket, and
// PutObject over path-style URLs. It does not validate SigV4 signatures (neither
// does the real S2 in the harness), it only records and echoes object bodies.
type fakeS3 struct {
	url     string
	mu      sync.Mutex
	buckets map[string]bool
	objects map[string][]byte // "bucket/key" -> body
	puts    []string          // ordered "bucket/key" of PutObject calls
}

func newFakeS3() *fakeS3 {
	return &fakeS3{
		buckets: map[string]bool{},
		objects: map[string][]byte{},
	}
}

func (f *fakeS3) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		// Path-style: /<bucket> or /<bucket>/<key>.
		parts := strings.SplitN(strings.Trim(r.URL.Path, "/"), "/", 2)
		if len(parts) == 0 || parts[0] == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		bucket := parts[0]
		key := ""
		if len(parts) == 2 {
			key = parts[1]
		}

		f.mu.Lock()
		defer f.mu.Unlock()

		switch {
		case key == "":
			// Bucket-level: HEAD existence, PUT create.
			if r.Method == http.MethodHead {
				if f.buckets[bucket] {
					w.WriteHeader(http.StatusOK)
					return
				}
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if r.Method == http.MethodPut {
				f.buckets[bucket] = true
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusMethodNotAllowed)
		default:
			if r.Method == http.MethodPut {
				body, _ := io.ReadAll(r.Body)
				f.objects[bucket+"/"+key] = body
				f.puts = append(f.puts, bucket+"/"+key)
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	return mux
}

func (f *fakeS3) cfg() config.S3Config {
	return config.S3Config{
		AccessKey:    "s2user",
		SecretKey:    "s2pass",
		Region:       "us-east-1",
		Endpoint:     f.URL(),
		OutputBucket: "funnel",
	}
}

func (f *fakeS3) URL() string { return f.url }

// NewFakeS3 starts an httptest server backed by the fake and returns it plus
// the config.S3Config pointing at it.
func NewFakeS3(t *testing.T) (*fakeS3, config.S3Config, func()) {
	t.Helper()
	f := newFakeS3()
	ts := httptest.NewServer(f.handler())
	f.url = ts.URL
	return f, f.cfg(), ts.Close
}

func TestPutObjectUploadsBody(t *testing.T) {
	f, cfg, close := NewFakeS3(t)
	defer close()

	c := NewClient(cfg)
	ctx := context.Background()
	if err := c.EnsureBucket(ctx, "funnel"); err != nil {
		t.Fatalf("EnsureBucket: %v", err)
	}
	payload := []byte("hello sprocket.toml")
	if err := c.PutObject(ctx, "funnel", "work/run-1/sprocket.toml", "application/toml", payload); err != nil {
		t.Fatalf("PutObject: %v", err)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.buckets["funnel"] {
		t.Errorf("bucket 'funnel' should have been created")
	}
	got, ok := f.objects["funnel/work/run-1/sprocket.toml"]
	if !ok {
		t.Fatalf("object not stored; objects=%v", f.objects)
	}
	if string(got) != string(payload) {
		t.Errorf("stored body = %q, want %q", got, payload)
	}
	if len(f.puts) != 1 {
		t.Errorf("PutObject calls = %d, want 1 (%v)", len(f.puts), f.puts)
	}
}

func TestEnsureBucketIsIdempotent(t *testing.T) {
	f, cfg, close := NewFakeS3(t)
	defer close()

	c := NewClient(cfg)
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if err := c.EnsureBucket(ctx, "funnel"); err != nil {
			t.Fatalf("EnsureBucket(%d): %v", i, err)
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.buckets["funnel"] {
		t.Error("bucket 'funnel' should exist")
	}
}

func TestPutObjectRejectsEmptyBucketOrKey(t *testing.T) {
	_, cfg, close := NewFakeS3(t)
	defer close()
	c := NewClient(cfg)
	ctx := context.Background()
	if err := c.PutObject(ctx, "", "k", "", []byte("x")); err == nil {
		t.Error("expected error for empty bucket")
	}
	if err := c.PutObject(ctx, "b", "", "", []byte("x")); err == nil {
		t.Error("expected error for empty key")
	}
}

func TestNewClientRegionDefaults(t *testing.T) {
	c := NewClient(config.S3Config{})
	if c.region != defaultRegion {
		t.Errorf("region = %q, want default %q", c.region, defaultRegion)
	}
	c2 := NewClient(config.S3Config{Region: "eu-west-1"})
	if c2.region != "eu-west-1" {
		t.Errorf("region = %q, want eu-west-1", c2.region)
	}
	// RunnerEndpoint is used when Endpoint is blank.
	c3 := NewClient(config.S3Config{Endpoint: "http://a", RunnerEndpoint: "http://b"})
	if c3.endpoint != "http://a" {
		t.Errorf("endpoint = %q, want http://a", c3.endpoint)
	}
	c4 := NewClient(config.S3Config{Endpoint: "", RunnerEndpoint: "http://b"})
	if c4.endpoint != "http://b" {
		t.Errorf("endpoint = %q, want http://b (fallback)", c4.endpoint)
	}
}
