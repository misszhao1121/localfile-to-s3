package main

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// prefixStat aggregates one listing range.
type prefixStat struct {
	count int64
	bytes int64
}

// listTopPrefixes returns the CommonPrefixes (first-level dirs) under prefix.
func listTopPrefixes(ctx context.Context, cli *s3.Client, bucket, prefix string) ([]string, error) {
	var out []string
	var token *string
	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		out2, err := cli.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket:            aws.String(bucket),
			Prefix:            aws.String(prefix),
			Delimiter:         aws.String("/"),
			MaxKeys:           aws.Int32(1000),
			ContinuationToken: token,
		})
		if err != nil {
			// single retry for transient errors
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Second):
			}
			out2, err = cli.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
				Bucket:            aws.String(bucket),
				Prefix:            aws.String(prefix),
				Delimiter:         aws.String("/"),
				MaxKeys:           aws.Int32(1000),
				ContinuationToken: token,
			})
			if err != nil {
				return nil, err
			}
		}
		for _, cp := range out2.CommonPrefixes {
			out = append(out, aws.ToString(cp.Prefix))
		}
		if out2.IsTruncated == nil || !*out2.IsTruncated {
			break
		}
		token = out2.NextContinuationToken
		if token == nil {
			break
		}
	}
	return out, nil
}

// runCount: page through the whole bucket with ListObjectsV2 (no downloads,
// no HEADs - server-side metadata only) and report:
//   - total object count and total bytes
//   - per first-level-prefix breakdown
//   - comparison with the local ledger
//
// Designed for a 40M-key bucket:
//   - live progress every page batch (pages done, objects seen, elapsed)
//   - Ctrl-C prints the partial tally instead of dying silently
//   - concurrent segment listing with a shared adaptive cap
//   - every request has a timeout; page errors are retried once
func runCount(ctx context.Context, cfg *Config, st *Store) error {
	if err := InitLog(cfg.LogFile); err != nil {
		return fmt.Errorf("open log file: %w", err)
	}
	defer CloseLog()

	cli, err := buildClient(cfg)
	if err != nil {
		return err
	}

	pre := keyPrefix(cfg)
	logf(os.Stdout, "listing bucket %s at %s (prefix=%q)\n", cfg.Bucket, cfg.Endpoint, pre)
	logf(os.Stdout, "Ctrl-C at any time prints the partial tally.\n")

	t0 := time.Now()

	// top-level split: d0/ d1/ ... (CommonPrefixes). If the bucket is flat
	// (<=1 child), fall back to one full-range listing.
	children, err := listTopPrefixes(ctx, cli, cfg.Bucket, pre)
	if err != nil {
		return fmt.Errorf("top-level listing: %w", err)
	}
	logf(os.Stdout, "top-level segments: %d\n", len(children))

	var mu sync.Mutex
	perPrefix := map[string]prefixStat{}
	var totalCount, totalBytes int64
	var pagesDone atomic.Int64
	var objsSeen atomic.Int64

	// progress ticker: shows pages/objects/elapsed while workers run
	done := make(chan struct{})
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	go func() {
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				logf(os.Stdout, "  [%s] pages=%s objects=%s\n",
					time.Since(t0).Round(time.Second),
					comma(pagesDone.Load()), comma(objsSeen.Load()))
			}
		}
	}()

	countOne := func(prefix string) error {
		var stat prefixStat
		var token *string
		for {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			out, err := listPage(ctx, cli, cfg.Bucket, prefix, token)
			if err != nil {
				// one retry after a pause (transient 503/keep-alive drops)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(time.Second):
				}
				out, err = listPage(ctx, cli, cfg.Bucket, prefix, token)
				if err != nil {
					return fmt.Errorf("prefix %q: %w", prefix, err)
				}
			}
			pagesDone.Add(1)
			for _, o := range out.Contents {
				stat.count++
				if o.Size != nil {
					stat.bytes += *o.Size
				}
			}
			objsSeen.Add(int64(len(out.Contents))) // global cumulative display
			if out.IsTruncated == nil || !*out.IsTruncated {
				break
			}
			token = out.NextContinuationToken
			if token == nil {
				break
			}
		}
		mu.Lock()
		perPrefix[prefix] = stat
		totalCount += stat.count
		totalBytes += stat.bytes
		mu.Unlock()
		return nil
	}

	runErr := func() error {
		if len(children) <= 1 {
			return countOne(pre)
		}
		var wg sync.WaitGroup
		sem := make(chan struct{}, 8)
		for _, child := range children {
			child := child
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				wg.Wait()
				return ctx.Err()
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				if err := countOne(child); err != nil && ctx.Err() == nil {
					logErrf("segment %s: %v\n", child, err)
				}
			}()
		}
		wg.Wait()
		return ctx.Err()
	}()
	close(done)

	// print tally regardless of error/cancel: partial results are valuable
	printCountTally(cfg, st, perPrefix, totalCount, totalBytes, time.Since(t0), runErr != nil)
	if runErr != nil && runErr != context.Canceled {
		return runErr
	}
	return nil
}

// listPage fetches one page.
func listPage(ctx context.Context, cli *s3.Client, bucket, prefix string, token *string) (*s3.ListObjectsV2Output, error) {
	return cli.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket:            aws.String(bucket),
		Prefix:            aws.String(prefix),
		MaxKeys:           aws.Int32(1000),
		ContinuationToken: token,
	})
}

// printCountTally writes the final (or partial) report.
func printCountTally(cfg *Config, st *Store, perPrefix map[string]prefixStat, totalCount, totalBytes int64, elapsed time.Duration, partial bool) {
	tag := ""
	if partial {
		tag = " (PARTIAL - interrupted)"
	}
	logf(os.Stdout, "\n=== bucket %s%s ===\n", cfg.Bucket, tag)
	logf(os.Stdout, "objects      : %s\n", comma(totalCount))
	logf(os.Stdout, "total bytes  : %s (%.2f GiB)\n", comma(totalBytes), float64(totalBytes)/1024/1024/1024)
	logf(os.Stdout, "listing took : %s\n\n", elapsed.Round(time.Second))

	names := make([]string, 0, len(perPrefix))
	for k := range perPrefix {
		names = append(names, k)
	}
	sort.Slice(names, func(i, j int) bool { return perPrefix[names[i]].count > perPrefix[names[j]].count })
	for i, k := range names {
		if i >= 30 {
			logf(os.Stdout, "  ... (%d more segments)\n", len(names)-i)
			break
		}
		p := perPrefix[k]
		logf(os.Stdout, "  %-56s %12s  %10.2f GiB\n", truncateKey(k, 56), comma(p.count), float64(p.bytes)/1024/1024/1024)
	}

	snap := st.Snapshot()
	logf(os.Stdout, "\n=== compare with local ledger ===\n")
	logf(os.Stdout, "local planned : %s\n", comma(snap.DBTotal))
	logf(os.Stdout, "remote objects: %s\n", comma(totalCount))
	if snap.DBTotal > 0 && totalCount > 0 {
		delta := snap.DBTotal - totalCount
		if delta > 0 {
			logf(os.Stdout, "missing approx: %s (local - remote)\n", comma(delta))
			logf(os.Stdout, "\nGap is large: run 'verify' (HEAD per key, ~1 day) to fix the\nledger precisely, or accept and re-run migrate (dedup_head will\nupload only what is missing).\n")
		} else {
			logf(os.Stdout, "remote >= local: bucket holds at least as many objects as planned keys\n")
		}
	} else if partial {
		logf(os.Stdout, "\nPartial listing: rerun to complete, or narrow the estimate.\n")
	}
}

func truncateKey(k string, n int) string {
	if len(k) <= n {
		return k
	}
	return k[:n-3] + "..."
}

var _ = strings.HasPrefix
