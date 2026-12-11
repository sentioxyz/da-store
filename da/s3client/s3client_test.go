package s3client

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// responseError builds the error chain the SDK returns for an HTTP error.
func responseError(status int, code string) error {
	var apiError error = &smithy.GenericAPIError{Code: code}
	if code == "" {
		apiError = errors.New("no body")
	}
	return fmt.Errorf("operation error: %w", &awshttp.ResponseError{ResponseError: &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}},
		Err:      apiError,
	}})
}

func TestClassification(t *testing.T) {
	cases := []struct {
		name                                 string
		err                                  error
		notFound, preconditionFailed, locked bool
	}{
		{name: "nil", err: nil},
		{name: "missing key", err: responseError(404, "NoSuchKey"), notFound: true},
		{name: "missing on HEAD", err: responseError(404, ""), notFound: true},
		{name: "missing bucket", err: responseError(404, "NoSuchBucket")},
		{name: "precondition", err: responseError(412, "PreconditionFailed"), preconditionFailed: true},
		{name: "bucket lock", err: responseError(409, "ObjectLockedByBucketPolicy"), locked: true},
		{name: "other conflict", err: responseError(409, "OperationAborted")},
		{name: "server error", err: responseError(500, "InternalError")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsNotFound(tc.err); got != tc.notFound {
				t.Errorf("IsNotFound = %t, want %t", got, tc.notFound)
			}
			if got := IsPreconditionFailed(tc.err); got != tc.preconditionFailed {
				t.Errorf("IsPreconditionFailed = %t, want %t", got, tc.preconditionFailed)
			}
			if got := IsLocked(tc.err); got != tc.locked {
				t.Errorf("IsLocked = %t, want %t", got, tc.locked)
			}
		})
	}
}
