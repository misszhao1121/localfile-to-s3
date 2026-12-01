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
	"bufio"
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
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

// loadConf reads a rustfs-migrate style key = value file (comments, quotes OK).
func loadConf(path string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	kv := map[string]string{}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if i := strings.Index(line, "#"); i > 0 && !strings.HasPrefix(line, "http") {
			line = strings.TrimSpace(line[:i])
		}
		eq := strings.Index(line, "=")
		if eq <= 0 {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(line[:eq]))
		val := strings.Trim(strings.TrimSpace(line[eq+1:]), `"'`)
		kv[key] = val
	}
	return kv, sc.Err()
}

// flagSet reports whether the user explicitly provided the flag.
func flagSet(name string) bool {
	found := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == name {
			found = true
		}
	})
	return found
}

func main() {
	confPath := flag.String("conf", "", "rustfs-migrate config.conf to reuse (flags override)")
	src := flag.String("src", "", "local source directory")
	endpoint := flag.String("endpoint", "", "S3 endpoint (http://host:port)")
	bucket := flag.String("bucket", "", "target bucket")
	ak := flag.String("ak", os.Getenv("S3UP_AK"), "access key (or env S3UP_AK)")
	sk := flag.String("sk", os.Getenv("S3UP_SK"), "secret key (or env S3UP_SK)")
	region := flag.String("region", "", "region string (default us-east-1)")
	prefix := flag.String("prefix", "", "optional key prefix")
	workers := flag.Int("workers", 0, "concurrent uploads (default 64)")
	retries := flag.Int("retries", 0, "per-file attempts (default 5)")
	timeout := flag.Int("timeout", 0, "request timeout seconds (default 60)")
	force := flag.Bool("force", false, "skip HEAD check, always PUT")
	failedPath := flag.String("failed", "s3up-failed.txt", "file to record failed keys")
	flag.Parse()

	// early fatal helper (usable anywhere in main)
	badInit := func(msg string) {
		fmt.Fprintln(os.Stderr, "error:", msg)
		os.Exit(1)
	}

	// base values from config file (when -conf given), flags override
	kv := map[string]string{}
	if *confPath != "" {
		var confErr error
		kv, confErr = loadConf(*confPath)
		if confErr != nil {
			badInit(fmt.Sprintf("read -conf: %v", confErr))
		}
	}
	pick := func(flagVal string, set bool, key, fallback string) string {
		if set && flagVal != "" {
			return flagVal
		}
		if v, ok := kv[key]; ok && v != "" {
			return v
		}
		return fallback
	}
	pickInt := func(flagVal int, set bool, key string, fallback int) int {
		if set {
			return flagVal
		}
		if v, ok := kv[key]; ok {
			if n, aerr := strconv.Atoi(v); aerr == nil && n > 0 {
				return n
			}
		}
		return fallback
	}

	srcV := pick(*src, flagSet("src"), "source_root", "")
	endpointV := pick(*endpoint, flagSet("endpoint"), "endpoint", "")
	bucketV := pick(*bucket, flagSet("bucket"), "bucket", "")
	akV := pick(*ak, flagSet("ak"), "access_key", os.Getenv("S3UP_AK"))
	skV := pick(*sk, flagSet("sk"), "secret_key", os.Getenv("S3UP_SK"))
	regionV := pick(*region, flagSet("region"), "region", "us-east-1")
	prefixV := pick(*prefix, flagSet("prefix"), "prefix", "")
	workersV := pickInt(*workers, flagSet("workers"), "workers", 64)
	retriesV := pickInt(*retries, flagSet("retries"), "max_retries", 5)
	timeoutV := pickInt(*timeout, flagSet("timeout"), "http_timeout_sec", 60)

	bad := func(msg string) {
		fmt.Fprintln(os.Stderr, "error:", msg)
		fmt.Fprintln(os.Stderr, "usage: s3up -conf config.conf   (or)   s3up -src DIR -endpoint http://host:9000 -bucket B -ak KEY -sk SECRET")
		os.Exit(1)
	}
	if srcV == "" || endpointV == "" || bucketV == "" || akV == "" || skV == "" {
		missing := []string{}
		if srcV == "" {
			missing = append(missing, "-src/source_root")
		}
		if endpointV == "" {
			missing = append(missing, "-endpoint")
		}
		if bucketV == "" {
			missing = append(missing, "-bucket")
		}
		if akV == "" {
			missing = append(missing, "-ak")
		}
		if skV == "" {
			missing = append(missing, "-sk")
		}
		bad("missing: " + strings.Join(missing, ", "))
	}
	if workersV < 1 {
		workersV = 64
	}
	st, err := os.Stat(srcV)
	if err != nil || !st.IsDir() {
		bad(fmt.Sprintf("-src %s is not a directory", srcV))
	}
	absSrc, err := filepath.Abs(srcV)
	if err != nil {
		bad(err.Error())
	}
	keyPfx := prefixV
	if keyPfx != "" && !strings.HasSuffix(keyPfx, "/") {
		keyPfx += "/"
	}

	failedFile, err := os.Create(*failedPath)
	if err != nil {
		bad(fmt.Sprintf("cannot create failed log %s: %v", *failedPath, err))
	}
	defer failedFile.Close()

	cli := newClient(endpointV, regionV, akV, skV, workersV, timeoutV)

	ctx, stop := signalCtx()
	defer stop()

	fmt.Printf("s3up: %s -> %s bucket %s (workers=%d, retries=%d, force=%v)\n",
		absSrc, endpointV, bucketV, workersV, retriesV, *force)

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
	tasksCh := make(chan task, workersV*4)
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
	for i := 0; i < workersV; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range tasksCh {
				key := keyPfx + t.rel
				n := uploadOne(ctx, cli, bucketV, key, t.abs, t.size, retriesV, &retried, *force)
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

// uploadOne returns 0=uploaded, 1=skipped(identical), 2=failed, 3=canceled.
//
// Skip logic (unless force): HEAD the key, then
//   - missing              -> PUT
//   - size differs         -> PUT
//   - size equal + ETag == local MD5 (or ETag unreadable) -> SKIP
//   - size equal + ETag != MD5 (multipart ETags can't be compared) -> PUT
func uploadOne(ctx context.Context, cli *s3.Client, bucket, key, path string, size int64, retries int, retried *atomic.Int64, force bool) int {
	if !force {
		out, err := cli.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		if err == nil {
			remoteSize := int64(-1)
			if out.ContentLength != nil {
				remoteSize = *out.ContentLength
			}
			if remoteSize == size {
				etag := strings.Trim(aws.ToString(out.ETag), `"`)
				if etag == "" || strings.Contains(etag, "-") {
					// no ETag, or multipart upload ETag (not content MD5):
					// cannot verify content; fall back to size-only skip
					return 1
				}
				localMD5, merr := fileMD5(path, size)
				if merr != nil {
					return 2
				}
				if strings.EqualFold(etag, localMD5) {
					return 1 // identical content
				}
				// same size, different content: re-upload (overwrite)
			}
			// missing or size differs: PUT below
		} else if !retryable(err) && !isNotFound(err) {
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

// fileMD5 streams the file and returns the lowercase hex MD5.
func fileMD5(path string, size int64) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := md5.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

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
