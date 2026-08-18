package activities

import (
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Activities holds the shared clients used by all activity methods.
type Activities struct {
	S3Client *s3.Client
	PGPool   *pgxpool.Pool
	Bucket   string
	Prefix   string
}
