// Package s3client builds the S3 client shared by the s3 payload backend
// (da/blob/s3) and the s3 pin store (da/ctl/s3), and classifies the S3
// errors both translate into the core's sentinel errors.
//
// The client is validated against Cloudflare R2 (production) and MinIO
// (tests). It deliberately reads no ambient AWS configuration: no shared
// config files, no default credential chain.
package s3client

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// DefaultRegion is the signing region R2 expects.
const DefaultRegion = "auto"

// Config names one S3-compatible endpoint and its static credentials.
type Config struct {
	// Endpoint is the service base URL, e.g.
	// https://<account_id>.r2.cloudflarestorage.com.
	Endpoint string
	// Region is the SigV4 signing region; empty means DefaultRegion.
	Region          string
	AccessKeyID     string
	SecretAccessKey string
	// AllowHTTP permits a plaintext http:// endpoint (dev mode and MinIO
	// tests only).
	AllowHTTP bool
}

// Validate reports the first configuration error, if any.
func (c Config) Validate() error {
	if strings.TrimSpace(c.Endpoint) == "" {
		return errors.New("s3 endpoint must be configured")
	}
	parsed, err := url.Parse(c.Endpoint)
	if err != nil || parsed.Host == "" {
		return fmt.Errorf("s3 endpoint %q is not an absolute URL", c.Endpoint)
	}
	switch parsed.Scheme {
	case "https":
	case "http":
		if !c.AllowHTTP {
			return fmt.Errorf("s3 endpoint %q must use https outside dev mode", c.Endpoint)
		}
	default:
		return fmt.Errorf("s3 endpoint %q must use https", c.Endpoint)
	}
	if c.AccessKeyID == "" || c.SecretAccessKey == "" {
		return errors.New("s3 access key id and secret access key must be configured")
	}
	return nil
}

// New builds a client for cfg.
//
//   - Path-style addressing: works on R2 and MinIO alike.
//   - Request checksums only when an operation requires them. The flexible
//     checksums aws-sdk-go-v2 enables by default break signing on some
//     S3-compatible services, and the payload bytes are verified by
//     content hash in core anyway.
//   - HTTP 429 and R2's TooManyRequests error code are retryable: R2 allows
//     one write per second per key and the SDK does not treat R2's code as
//     a throttle.
func New(cfg Config) (*s3.Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	region := cfg.Region
	if region == "" {
		region = DefaultRegion
	}
	retryer := retry.NewStandard(func(options *retry.StandardOptions) {
		options.Retryables = append(append([]retry.IsErrorRetryable(nil), options.Retryables...),
			retry.RetryableHTTPStatusCode{Codes: map[int]struct{}{http.StatusTooManyRequests: {}}},
			retry.RetryableErrorCode{Codes: map[string]struct{}{"TooManyRequests": {}}},
		)
	})
	return s3.New(s3.Options{
		BaseEndpoint:               aws.String(cfg.Endpoint),
		Region:                     region,
		Credentials:                credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey, ""),
		UsePathStyle:               true,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
		Retryer:                    retryer,
	}), nil
}

// lockedCode is R2's error code for a write refused by a Bucket Lock rule.
// R2 evaluates the lock before preconditions, so a create-if-absent on an
// existing key in a locked bucket answers 409 with this code, not 412.
const lockedCode = "ObjectLockedByBucketPolicy"

// IsPreconditionFailed reports a failed If-Match / If-None-Match (HTTP 412).
func IsPreconditionFailed(err error) bool {
	return statusCode(err) == http.StatusPreconditionFailed || errorCode(err) == "PreconditionFailed"
}

// IsLocked reports a write or delete refused by an R2 Bucket Lock.
func IsLocked(err error) bool {
	return errorCode(err) == lockedCode
}

// IsNotFound reports a missing object (HTTP 404, NoSuchKey or NotFound). A
// missing bucket (NoSuchBucket) is a misconfiguration, not a missing object,
// and is reported as an error. A HEAD response has no body, so a missing
// bucket there is indistinguishable and still reads as a missing object.
func IsNotFound(err error) bool {
	code := errorCode(err)
	if code == "NoSuchBucket" {
		return false
	}
	return statusCode(err) == http.StatusNotFound || code == "NoSuchKey" || code == "NotFound"
}

func statusCode(err error) int {
	var response *awshttp.ResponseError
	if errors.As(err, &response) {
		return response.HTTPStatusCode()
	}
	return 0
}

func errorCode(err error) string {
	var apiError smithy.APIError
	if errors.As(err, &apiError) {
		return apiError.ErrorCode()
	}
	return ""
}
