// s3up: minimal "upload local dir to S3, skip what's already there".
//
// One command, one pass, no state files:
//   walk source dir -> HEAD each key -> skip if exists with same size -> PUT otherwise
//
// Flags:
//   -src        local directory (required)
//   -endpoint   S3 endpoint, e.g. http://10.68.250.205:9000 (required)
//   -bucket     target bucket (required)
//   -ak         access key (required; or env S3UP_AK)
//   -sk         secret key (required; or env S3UP_SK)
//   -region     region string (default us-east-1)
//   -prefix     optional object key prefix prepended to relative paths
//   -workers    concurrent uploads (default 64)
//   -retries    per-file attempts (default 5)
//   -timeout    request timeout seconds (default 60)
//   -force      skip HEAD check, always PUT (default false)
//   -failed     file to record failed keys (default s3up-failed.txt)
//
// Output: one progress line every 5s; Ctrl-C stops cleanly.
// Exit codes: 0 all done, 1 config error, 2 some files failed.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithy "github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

type task struct {
	rel  string // relative path = object key
	abs  string
	size int64
}

func main() {
	src := flag.String("src", "", "local source directory")
	endpoint := flag.String("endpoint", "", "S3 endpoint (http://host:port)")
	bucket := flag.String("bucket", "", "target bucket")
	ak := flag.String("ak", os.Getenv("S3UP_AK"), "access key (or env S3UP_AK)")
	sk := flag.String("sk", os.Getenv("S3UP_SK"), "secret key (or env S3UP_SK)")
	region := flag.String("region", "us-east-1", "region string")
	prefix := flag.String("prefix", "", "optional key prefix")
	workers := flag.Int("workers", 64, "concurrent uploads")
	retries := flag.Int("retries", 5, "per-file attempts")
	timeout := flag.Int("timeout", 60, "request timeout seconds")
	force := flag.Bool("force", false, "skip HEAD check, always PUT")
	failedPath := flag.String("failed", "s3up-failed.txt", "file to record failed keys")
	flag.Parse()

	bad := func(msg string) {
		fmt.Fprintln(os.Stderr, "error:", msg)
		fmt.Fprintln(os.Stderr, "usage: s3up -src /data/dir -endpoint http://host:9000 -bucket mybucket -ak KEY -sk SECRET")
		os.Exit(1)
	}
	if *src == "" || *endpoint == "" || *bucket == "" || *ak == "" || *sk == "" {
		bad("-src, -endpoint, -bucket, -ak, -sk are required")
	}
	if *workers < 1 {
		bad("-workers must be >= 1")
	}
	st, err := os.Stat(*src)
	if err != nil || !st.IsDir() {
		bad(fmt.Sprintf("-src %s is not a directory", *src))
	}
	absSrc, err := filepath.Abs(*src)
	if err != nil {
		bad(err.Error())
	}
	keyPfx := *prefix
	if keyPfx != "" && !strings.HasSuffix(keyPfx, "/") {
		keyPfx += "/"
	}

	failedFile, err := os.Create(*failedPath)
	if err != nil {
		bad(fmt.Sprintf("cannot create failed log %s: %v", *failedPath, err))
	}
	defer failedFile.Close()

	cli := newClient(*endpoint, *region, *ak, *sk, *workers, *timeout)

	ctx, stop := signalCtx()
	defer stop()

	t0 := time.Now()
	var scanned, uploaded, skipped, failed, bytesUp, retried atomic.Int64

	done := make(chan struct{})
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			case <-t.C:
				sec := time.Since(t0).Seconds()
				var rate float64
				if sec > 0 {
					rate = float64(uploaded.Load()) / sec
				}
				fmt.Printf("[%s] scanned=%d uploaded=%d skipped=%d failed=%d retry=%d rate=%.0f obj/s\n",
					time.Since(t0).Round(time.Second), scanned.Load(), uploaded.Load(),
					skipped.Load(), failed.Load(), retried.Load(), rate)
			}
		}
	}()

	// streaming walk -> upload pool. No full in-memory task list: this is what
	// makes 40M files possible with constant memory.
	tasksCh := make(chan task, *workers*4)
	go func() {
		defer close(tasksCh)
		werr := filepath.WalkDir(absSrc, func(p string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !d.Type().IsRegular() {
				return nil
			}
			info, ierr := d.Info()
			if ierr != nil {
				return nil // vanished mid-walk
			}
			rel, rerr := filepath.Rel(absSrc, p)
			if rerr != nil {
				return nil
			}
			rel = filepath.ToSlash(rel)
			scanned.Add(1)
			select {
			case tasksCh <- task{rel: rel, abs: p, size: info.Size()}:
			case <-ctx.Done():
				return ctx.Err()
			}
			return nil
		})
		if werr != nil && ctx.Err() == nil {
			fmt.Fprintf(os.Stderr, "walk error: %v\n", werr)
		}
	}()

	var wg sync.WaitGroup
	for i := 0; i < *workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range tasksCh {
				key := keyPfx + t.rel
				n := uploadOne(ctx, cli, *bucket, key, t.abs, t.size, *retries, &retried, *force)
				switch n {
				case 0:
					uploaded.Add(1)
					bytesUp.Add(t.size)
				case 1:
					skipped.Add(1)
				case 2:
					failed.Add(1)
					fmt.Fprintf(os.Stderr, "FAILED %s\n", t.rel)
					fmt.Fprintln(failedFile, t.rel)
				case 3:
					// canceled: stop consuming, drain so the scanner can exit
					for range tasksCh {
					}
					return
				}
			}
		}()
	}
	wg.Wait()
	close(done)

	sec := time.Since(t0).Seconds()
	var rate float64
	if sec > 0 {
		rate = float64(uploaded.Load()) / sec
	}
	fmt.Printf("\ndone in %s: scanned=%d uploaded=%d skipped=%d failed=%d retry=%d (%.1f MiB, %.0f obj/s)\n",
		time.Since(t0).Round(time.Second), scanned.Load(), uploaded.Load(), skipped.Load(),
		failed.Load(), retried.Load(), float64(bytesUp.Load())/1024/1024, rate)
	if failed.Load() > 0 {
		fmt.Fprintf(os.Stderr, "failed keys written to %s\n", *failedPath)
		os.Exit(2)
	}
}

// uploadOne returns 0=uploaded, 1=skipped(exists, same size), 2=failed, 3=canceled.
func uploadOne(ctx context.Context, cli *s3.Client, bucket, key, path string, size int64, retries int, retried *atomic.Int64, force bool) int {
	if !force {
		// HEAD: skip when present with same size
		out, err := cli.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		if err == nil {
			if out.ContentLength != nil && *out.ContentLength == size {
				return 1
			}
			// exists but size differs: fall through to PUT (overwrite)
		} else if !retryable(err) && !isNotFound(err) {
			// non-retryable HEAD failure (e.g. access denied): treat as failure
			return 2
		}
	}

	var body []byte
	var lastErr error
	for attempt := 0; attempt < retries; attempt++ {
		if ctx.Err() != nil {
			return 3
		}
		if attempt > 0 {
			retried.Add(1)
			time.Sleep(time.Duration(200*(1<<attempt)) * time.Millisecond)
		}
		data, rerr := os.ReadFile(path)
		if rerr != nil {
			if os.IsNotExist(rerr) {
				return 1 // vanished at source: nothing to do
			}
			return 2
		}
		body = data
		_, perr := cli.PutObject(ctx, &s3.PutObjectInput{
			Bucket:        aws.String(bucket),
			Key:           aws.String(key),
			Body:          byteReader(body),
			ContentLength: aws.Int64(int64(len(body))),
		})
		if perr == nil {
			return 0
		}
		if !retryable(perr) {
			return 2
		}
		lastErr = perr
	}
	if lastErr != nil {
		fmt.Fprintf(os.Stderr, "  err: %s: %v\n", key, lastErr)
	}
	return 2
}

func byteReader(b []byte) io.Reader { return strings.NewReader(string(b)) }

func newClient(endpoint, region, ak, sk string, workers, timeoutSec int) *s3.Client {
	awsCfg, err := config.LoadDefaultConfig(context.Background(),
		config.WithRegion(region),
		config.WithCredentialsProvider(aws.CredentialsProviderFunc(func(ctx context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: ak, SecretAccessKey: sk}, nil
		})),
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
	tr := &http.Transport{
		Proxy:               nil,
		MaxIdleConns:        workers * 2,
		MaxIdleConnsPerHost: workers * 2,
		MaxConnsPerHost:     workers * 2,
		IdleConnTimeout:     90 * time.Second,
		DialContext: (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:   false,
	}
	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
		o.RetryMaxAttempts = 3
		o.RetryMode = aws.RetryModeStandard
		o.HTTPClient = &http.Client{Transport: tr, Timeout: time.Duration(timeoutSec) * time.Second}
	})
}

func retryable(err error) bool {
	if err == nil {
		return false
	}
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) {
		switch re.HTTPStatusCode() {
		case 500, 502, 503, 504, 429, 408:
			return true
		}
		return false
	}
	var ae smithy.APIError
	if errors.As(err, &ae) {
		switch ae.ErrorCode() {
		case "SlowDown", "RequestTimeout", "InternalError", "ServiceUnavailable", "ThrottlingException":
			return true
		}
		return false
	}
	var ne net.Error
	return errors.As(err, &ne) || err == context.DeadlineExceeded
}

func isNotFound(err error) bool {
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) && re.HTTPStatusCode() == 404 {
		return true
	}
	var ae smithy.APIError
	return errors.As(err, &ae) && (ae.ErrorCode() == "NotFound" || ae.ErrorCode() == "NoSuchKey")
}
