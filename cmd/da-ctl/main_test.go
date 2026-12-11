package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestArgumentErrors(t *testing.T) {
	env := map[string]string{
		"DA_STORE_S3_ENDPOINT": "https://primary.example", "DA_STORE_S3_ACCESS_KEY_ID": "k", "DA_STORE_S3_SECRET_ACCESS_KEY": "s",
		"DA_STORE_PAYLOAD_BUCKET": "payload", "DA_STORE_CONTROL_BUCKET": "control",
		"DA_STORE_ARCHIVE_S3_ENDPOINT": "https://archive.example", "DA_STORE_ARCHIVE_S3_ACCESS_KEY_ID": "k", "DA_STORE_ARCHIVE_S3_SECRET_ACCESS_KEY": "s",
		"DA_STORE_ARCHIVE_PAYLOAD_BUCKET": "payload", "DA_STORE_ARCHIVE_CONTROL_BUCKET": "control",
	}
	for _, test := range []struct{ args, want string }{
		{"", "help"},
		{"drop-everything", "unknown command"},
		{"restore-control", "needs --from"},
		{"restore-control --from latest extra", "unexpected argument"},
		{"reconcile-payloads --only both", "--only must be"},
		{"reconcile-payloads --archive-s3-endpoint https://primary.example", "same bucket"},
		{"reconcile-payloads --s3-endpoint http://rustfs.example:9000", "primary tier"},
		{"list-snapshots --archive-s3-endpoint http://r2.example", "archive tier"},
		{"list-snapshots --apply", "not defined"},
	} {
		var stdout, stderr bytes.Buffer
		err := run(context.Background(), strings.Fields(test.args), func(name string) string { return env[name] }, &stdout, &stderr)
		if err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("da-ctl %s: err = %v, want %q", test.args, err, test.want)
		}
	}
}
