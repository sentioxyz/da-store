package snapshot

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/sentioxyz/da-store/da/s3client"
)

const (
	namePrefix = "snap/"
	nameSuffix = ".jsonl.gz"
)

// Info describes a stored snapshot. Its name carries the creation time and
// the record count: snap/<unix_ms>-<records>.jsonl.gz.
type Info struct {
	Name      string
	CreatedMS int64
	Records   int
	Size      int64
}

// Created is the snapshot's creation time.
func (i Info) Created() time.Time { return time.UnixMilli(i.CreatedMS).UTC() }

func objectName(createdMS int64, records int) string {
	return fmt.Sprintf("%s%013d-%d%s", namePrefix, createdMS, records, nameSuffix)
}

func parseName(name string) (Info, bool) {
	rest, ok := strings.CutPrefix(name, namePrefix)
	if !ok {
		return Info{}, false
	}
	if rest, ok = strings.CutSuffix(rest, nameSuffix); !ok {
		return Info{}, false
	}
	created, records, ok := strings.Cut(rest, "-")
	if !ok {
		return Info{}, false
	}
	createdMS, err := strconv.ParseInt(created, 10, 64)
	if err != nil {
		return Info{}, false
	}
	count, err := strconv.Atoi(records)
	if err != nil || objectName(createdMS, count) != name {
		return Info{}, false
	}
	return Info{Name: name, CreatedMS: createdMS, Records: count}, true
}

// Bucket stores snapshots under snap/ in an S3 bucket.
type Bucket struct {
	client *s3.Client
	bucket string
	prefix string
}

// NewBucket binds to bucket. keyPrefix goes before every key (tests only).
func NewBucket(client *s3.Client, bucket, keyPrefix string) (*Bucket, error) {
	if client == nil || bucket == "" {
		return nil, errors.New("snapshot: nil client or empty bucket")
	}
	return &Bucket{client: client, bucket: bucket, prefix: keyPrefix}, nil
}

func (b *Bucket) put(ctx context.Context, name string, file []byte) error {
	_, err := b.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(b.bucket), Key: aws.String(b.prefix + name),
		Body: bytes.NewReader(file), ContentLength: aws.Int64(int64(len(file))),
		ContentType: aws.String("application/gzip"),
	})
	if err != nil {
		return fmt.Errorf("snapshot: write %s: %w", name, err)
	}
	return nil
}

// Read returns the file stored as name.
func (b *Bucket) Read(ctx context.Context, name string) ([]byte, error) {
	output, err := b.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(b.prefix + name)})
	if s3client.IsNotFound(err) {
		return nil, fmt.Errorf("snapshot: %s does not exist", name)
	}
	if err != nil {
		return nil, fmt.Errorf("snapshot: read %s: %w", name, err)
	}
	defer output.Body.Close()
	file, err := io.ReadAll(output.Body)
	if err != nil {
		return nil, fmt.Errorf("snapshot: read %s: %w", name, err)
	}
	return file, nil
}

// List returns the stored snapshots, oldest first.
func (b *Bucket) List(ctx context.Context) ([]Info, error) {
	var infos []Info
	pager := s3.NewListObjectsV2Paginator(b.client, &s3.ListObjectsV2Input{Bucket: aws.String(b.bucket), Prefix: aws.String(b.prefix + namePrefix)})
	for pager.HasMorePages() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("snapshot: list: %w", err)
		}
		for _, object := range page.Contents {
			if info, ok := parseName(strings.TrimPrefix(aws.ToString(object.Key), b.prefix)); ok {
				info.Size = aws.ToInt64(object.Size)
				infos = append(infos, info)
			}
		}
	}
	slices.SortFunc(infos, func(x, y Info) int { return strings.Compare(x.Name, y.Name) })
	return infos, nil
}

// Latest returns the newest snapshot. Control records are never deleted, so
// a newest snapshot with fewer records than an earlier one was taken after
// records were lost; Latest then refuses and names the fullest one, for the
// operator to choose.
func (b *Bucket) Latest(ctx context.Context) (Info, error) {
	infos, err := b.List(ctx)
	if err != nil {
		return Info{}, err
	}
	if len(infos) == 0 {
		return Info{}, errors.New("snapshot: no snapshots")
	}
	newest, fullest := infos[len(infos)-1], infos[0]
	for _, info := range infos {
		if info.Records >= fullest.Records {
			fullest = info
		}
	}
	if newest.Records < fullest.Records {
		return Info{}, fmt.Errorf("snapshot: the newest snapshot %s has %d records but the earlier %s has %d, so it was probably taken after records were lost; name the one to use", newest.Name, newest.Records, fullest.Name, fullest.Records)
	}
	return newest, nil
}
