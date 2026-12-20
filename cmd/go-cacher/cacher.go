// Copyright 2023 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// The go-cacher binary is a cacher helper program that cmd/go can use.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"cloud.google.com/go/storage"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"golang.org/x/oauth2/google"

	"github.com/bradfitz/go-tool-cache/cacheproc"
	"github.com/bradfitz/go-tool-cache/cachers"
)

const defaultCacheKey = "v1"

// All the following env variable names are optional
const (
	// path to local disk directory. defaults to os.UserCacheDir()/go-cacher
	envVarDiskCacheDir = "GOCACHE_DISK_DIR"

	// S3 cache
	envVarS3CacheRegion        = "GOCACHE_AWS_REGION"
	envVarS3AwsAccessKey       = "GOCACHE_AWS_ACCESS_KEY"
	envVarS3AwsSecretAccessKey = "GOCACHE_AWS_SECRET_ACCESS_KEY"
	envVarS3AwsSessionToken    = "GOCACHE_AWS_SESSION_TOKEN"
	envVarS3AwsCredsProfile    = "GOCACHE_AWS_CREDS_PROFILE"
	envVarS3BucketName         = "GOCACHE_S3_BUCKET"

	// Remote cache namespace, shared by the S3 and GCS caches
	envVarCacheKey = "GOCACHE_CACHE_KEY"

	// S3-compatible endpoint (e.g. MinIO, LocalStack).
	// When set, the S3 client uses path-style addressing and this endpoint
	// instead of the AWS-resolved one. If GOCACHE_AWS_REGION is empty,
	// a dummy region of "us-east-1" is used so the SDK accepts the config.
	envVarS3CacheURL = "GOCACHE_S3_URL"

	// GCS cache. Credentials come from Application Default Credentials
	// (GOOGLE_APPLICATION_CREDENTIALS, gcloud, or the GCE/GKE metadata server).
	// STORAGE_EMULATOR_HOST points the client at an emulator.
	envVarGCSBucketName = "GOCACHE_GCS_BUCKET"

	// HTTP cache - optional cache server HTTP prefix (scheme and authority only);
	envVarHttpCacheServerBase = "GOCACHE_HTTP_SERVER_BASE"

	// Remote read-only mode. When "1" or "true" (any case), the cacher reads
	// from the remote cache but writes only the local disk cache. This is the
	// default of the -remote-read-only flag.
	envVarRemoteReadOnly = "GOCACHE_REMOTE_READ_ONLY"

	// Metrics CSV output. When set to a file path, the cacher writes one
	// CSV row per Counts-bearing layer in the cache chain at exit. The
	// file is overwritten; point at per-run filenames (e.g. $CI_JOB_ID.csv)
	// and aggregate externally for cross-run history.
	envVarMetricsCSV = "GOCACHE_METRICS_CSV"
)

var (
	verbose        = flag.Bool("verbose", false, "be verbose")
	remoteReadOnly = flag.Bool("remote-read-only", remoteReadOnlyFromEnv(osEnv{}),
		"read from the remote cache but never write to it (default from $"+envVarRemoteReadOnly+")")
)

type Env interface {
	Get(key string) string
}

type osEnv struct{}

func (osEnv) Get(key string) string {
	return os.Getenv(key)
}

func getAwsConfigFromEnv(ctx context.Context, env Env) (*aws.Config, error) {
	awsRegion := env.Get(envVarS3CacheRegion)
	if awsRegion == "" {
		// S3-compatible endpoints (MinIO etc.) don't care about region but
		// the SDK still requires one. Supply a dummy only when a custom URL
		// is set; otherwise require an explicit region so AWS misconfigs
		// aren't masked.
		if env.Get(envVarS3CacheURL) != "" {
			awsRegion = "us-east-1"
		} else {
			return nil, fmt.Errorf("%s not set", envVarS3CacheRegion)
		}
	}

	accessKey := env.Get(envVarS3AwsAccessKey)
	secretAccessKey := env.Get(envVarS3AwsSecretAccessKey)
	sessionToken := env.Get(envVarS3AwsSessionToken)
	if accessKey != "" && secretAccessKey != "" {
		cfg, err := config.LoadDefaultConfig(ctx,
			config.WithRegion(awsRegion),
			config.WithCredentialsProvider(credentials.StaticCredentialsProvider{
				Value: aws.Credentials{
					AccessKeyID:     accessKey,
					SecretAccessKey: secretAccessKey,
					SessionToken:    sessionToken,
				},
			}))
		if err != nil {
			return nil, err
		}
		return &cfg, nil
	}

	if credsProfile := env.Get(envVarS3AwsCredsProfile); credsProfile != "" {
		cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(awsRegion), config.WithSharedConfigProfile(credsProfile))
		if err != nil {
			return nil, err
		}
		return &cfg, nil
	}

	return nil, fmt.Errorf("no S3 credentials: set %s and %s (optionally with %s for STS/OIDC flows) or %s",
		envVarS3AwsAccessKey, envVarS3AwsSecretAccessKey, envVarS3AwsSessionToken, envVarS3AwsCredsProfile)
}

func maybeS3Cache(ctx context.Context, env Env) (cachers.RemoteCache, error) {
	bucket := env.Get(envVarS3BucketName)
	if bucket == "" {
		return nil, nil
	}
	// Bucket is set, so the user intends to use S3. Treat any config
	// failure as a hard error — previously these were swallowed and the
	// build silently ran with no remote cache.
	awsConfig, err := getAwsConfigFromEnv(ctx, env)
	if err != nil {
		return nil, fmt.Errorf("%s set but S3 cache cannot be configured: %w", envVarS3BucketName, err)
	}
	s3Client := s3.NewFromConfig(*awsConfig, func(o *s3.Options) {
		if u := env.Get(envVarS3CacheURL); u != "" {
			o.BaseEndpoint = &u
			o.UsePathStyle = true
		}
	})
	return cachers.NewS3Cache(s3Client, bucket, getCacheKey(env), *verbose), nil
}

func maybeGCSCache(ctx context.Context, env Env) (cachers.RemoteCache, error) {
	bucket := env.Get(envVarGCSBucketName)
	if bucket == "" {
		return nil, nil
	}
	// storage.NewClient tolerates missing credentials and fails on first use,
	// which would downgrade every build to local-only; check them up front.
	if os.Getenv("STORAGE_EMULATOR_HOST") == "" {
		if _, err := google.FindDefaultCredentials(ctx, storage.ScopeReadWrite); err != nil {
			return nil, fmt.Errorf("%s set but GCS cache cannot be configured: %w", envVarGCSBucketName, err)
		}
	}
	client, err := storage.NewClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s set but GCS cache cannot be configured: %w", envVarGCSBucketName, err)
	}
	return cachers.NewGCSCache(client, bucket, getCacheKey(env), *verbose), nil
}

func remoteReadOnlyFromEnv(env Env) bool {
	v := env.Get(envVarRemoteReadOnly)
	return v == "1" || strings.EqualFold(v, "true")
}

func getCacheKey(env Env) string {
	if cacheKey := env.Get(envVarCacheKey); cacheKey != "" {
		return cacheKey
	}
	return defaultCacheKey
}

func getCache(ctx context.Context, env Env, verbose bool) cachers.LocalCache {
	dir := getDir(env)
	var local cachers.LocalCache = cachers.NewSimpleDiskCache(verbose, dir)

	remote, err := maybeS3Cache(ctx, env)
	if err != nil {
		log.Fatal(err)
	}
	if remote == nil {
		remote, err = maybeGCSCache(ctx, env)
		if err != nil {
			log.Fatal(err)
		}
	}
	if remote == nil {
		remote, err = maybeHttpCache(env)
		if err != nil {
			log.Fatal(err)
		}
	}

	// Stats wrappers are needed for both verbose logs and CSV export.
	wantStats := verbose || env.Get(envVarMetricsCSV) != ""

	if remote != nil {
		return cachers.NewCombinedCache(local, remote, wantStats, *remoteReadOnly)
	}
	if wantStats {
		return cachers.NewLocalCacheStates(local)
	}
	return local
}

func maybeHttpCache(env Env) (cachers.RemoteCache, error) {
	serverBase := env.Get(envVarHttpCacheServerBase)
	if serverBase == "" {
		return nil, nil
	}
	return cachers.NewHttpCache(serverBase, *verbose), nil
}

func getDir(env Env) string {
	dir := env.Get(envVarDiskCacheDir)
	if dir == "" {
		d, err := os.UserCacheDir()
		if err != nil {
			log.Fatal(err)
		}
		d = filepath.Join(d, "go-cacher")
		dir = d
	}
	return dir
}

func main() {
	flag.Parse()
	env := &osEnv{}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cache := getCache(ctx, env, *verbose)
	proc := cacheproc.NewCacheProc(cache)
	runErr := proc.Run(ctx)

	// Write metrics even if Run returned an error — the counts collected
	// before the failure are still useful for post-mortem.
	if path := env.Get(envVarMetricsCSV); path != "" {
		if err := cachers.WriteStatsCSV(cache, path); err != nil {
			log.Printf("failed to write metrics CSV to %s: %v", path, err)
		}
	}

	if runErr != nil {
		log.Fatal(runErr)
	}
}
