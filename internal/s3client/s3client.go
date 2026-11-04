package s3client

// Package s3client is a minimal S3 client Turbine uses to upload objects to an
// S3-compatible backend (S2, MinIO, or AWS). It intentionally does only what
// Turbine needs — ensure a bucket exists and upload a single object — and is
// deliberately small, mirroring internal/tesclient. It uses path-style
// addressing with static SigV4 credentials so it works against the local S2
// server in the test harness as well as real AWS.
//
// Turbine reaches S3 from its own (host) perspective, so the endpoint comes
// from config.S3Config.Endpoint (falling back to RunnerEndpoint when unset);
// the runner *container* uses the container-view RunnerEndpoint separately and
// never talks to this client.

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/calypr/turbine/config"
)

// defaultRegion is used when config.S3Config.Region is empty (SigV4 requires a
// region; S2 / most S3-compatible backends accept any value).
const defaultRegion = "us-east-1"

// Client is a thin wrapper over an aws-sdk-go-v2 S3 client configured with the
// shared Turbine S3 access.
type Client struct {
	api      *s3.Client
	region   string
	endpoint string // resolved endpoint ("" for AWS default); informational
}

// NewClient builds an S3 client from the shared S3 config. Endpoint is the
// address Turbine (the host process) uses to reach S3; Region defaults to
// us-east-1 when empty; AccessKey/SecretKey are used as static SigV4
// credentials.
func NewClient(cfg config.S3Config) *Client {
	region := cfg.Region
	if region == "" {
		region = defaultRegion
	}
	endpoint := cfg.Endpoint
	if endpoint == "" {
		endpoint = cfg.RunnerEndpoint
	}

	awsCfg := aws.Config{
		Region:      region,
		Credentials: credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, ""),
	}
	if endpoint != "" {
		awsCfg.BaseEndpoint = aws.String(endpoint)
	}

	api := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.UsePathStyle = true
	})

	return &Client{api: api, region: region, endpoint: endpoint}
}

// EnsureBucket reports whether a bucket with the given name exists, creating
// it if it does not. Creation errors are surfaced unless they indicate the
// bucket already exists (a benign race or an already-provisioned bucket).
func (c *Client) EnsureBucket(ctx context.Context, bucket string) error {
	if bucket == "" {
		return fmt.Errorf("s3: ensure bucket: empty bucket name")
	}
	if _, err := c.api.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)}); err == nil {
		return nil
	}

	create := &s3.CreateBucketInput{Bucket: aws.String(bucket)}
	// Non-us-east-1 buckets must specify their location; us-east-1 is implicit.
	if c.region != defaultRegion {
		create.CreateBucketConfiguration = &s3types.CreateBucketConfiguration{
			LocationConstraint: s3types.BucketLocationConstraint(c.region),
		}
	}
	if _, cerr := c.api.CreateBucket(ctx, create); cerr != nil {
		var already *s3types.BucketAlreadyOwnedByYou
		var exists *s3types.BucketAlreadyExists
		if errors.As(cerr, &already) || errors.As(cerr, &exists) {
			return nil // benign: the bucket is already present
		}
		return fmt.Errorf("s3: create bucket %q: %w", bucket, cerr)
	}
	return nil
}

// PutObject uploads data as the object at bucket/key with an optional
// Content-Type (ignored when contentType is empty).
func (c *Client) PutObject(ctx context.Context, bucket, key, contentType string, data []byte) error {
	if bucket == "" || key == "" {
		return fmt.Errorf("s3: put object: empty bucket or key")
	}
	input := &s3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
		Body:   bytes.NewReader(data),
	}
	if contentType != "" {
		input.ContentType = aws.String(contentType)
	}
	if _, err := c.api.PutObject(ctx, input); err != nil {
		return fmt.Errorf("s3: put %s/%s: %w", bucket, key, err)
	}
	return nil
}
