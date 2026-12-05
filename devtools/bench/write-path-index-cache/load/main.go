// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

// Load generator for item writes against ExtendDB (or any DynamoDB endpoint).
//
// It creates a scratch table, then runs one timed step for each concurrency
// level. Every request writes an item under a key no other request uses, so
// the requests do not conflict with each other. For each step it prints the
// throughput and the client-side latency.
//
// -table plain is a table with a hash and a range key and nothing else.
// -table gsi adds two global secondary indexes, and every item carries their
// key attributes.
//
// -op put is an unconditional PutItem. -op put-new adds
// attribute_not_exists on the partition key, which makes the server read the
// item before it writes.
package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"flag"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}

func main() {
	endpoint := flag.String("endpoint", "", "endpoint URL, for example https://127.0.0.1:18443")
	caFile := flag.String("ca", "", "PEM certificate to trust for the endpoint (ExtendDB cert.pem)")
	region := flag.String("region", "us-east-1", "signing region")
	accessKey := flag.String("access-key", "", "access key ID")
	secretKey := flag.String("secret-key", "", "secret access key")
	levels := flag.String("levels", "1,8,32", "comma-separated concurrency levels")
	duration := flag.Duration("duration", 10*time.Second, "time for each level")
	op := flag.String("op", "put", "put (PutItem) or put-new (PutItem with attribute_not_exists)")
	tableKind := flag.String("table", "plain", "plain (keys only) or gsi (two global secondary indexes)")
	valueBytes := flag.Int("value-bytes", 256, "size of the value attribute")
	flag.Parse()

	if *endpoint == "" || *accessKey == "" || *secretKey == "" {
		fail("-endpoint, -access-key and -secret-key are required")
	}
	if *op != "put" && *op != "put-new" {
		fail("-op must be put or put-new")
	}
	if *tableKind != "plain" && *tableKind != "gsi" {
		fail("-table must be plain or gsi")
	}
	var concurrency []int
	for _, s := range strings.Split(*levels, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil || n < 1 {
			fail("bad level %q", s)
		}
		concurrency = append(concurrency, n)
	}
	maxConcurrency := slices.Max(concurrency)

	transport := &http.Transport{
		MaxConnsPerHost:     maxConcurrency,
		MaxIdleConns:        maxConcurrency,
		MaxIdleConnsPerHost: maxConcurrency,
	}
	if *caFile != "" {
		pem, err := os.ReadFile(*caFile)
		if err != nil {
			fail("read -ca: %v", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			fail("-ca has no certificate")
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	client := dynamodb.NewFromConfig(aws.Config{
		Region:           *region,
		BaseEndpoint:     endpoint,
		HTTPClient:       &http.Client{Transport: transport},
		Credentials:      credentials.NewStaticCredentialsProvider(*accessKey, *secretKey, ""),
		RetryMaxAttempts: 1,
	})

	ctx := context.Background()
	binaryAttr := func(name string) types.AttributeDefinition {
		return types.AttributeDefinition{AttributeName: aws.String(name), AttributeType: types.ScalarAttributeTypeB}
	}
	key := func(hash, rng string) []types.KeySchemaElement {
		return []types.KeySchemaElement{
			{AttributeName: aws.String(hash), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String(rng), KeyType: types.KeyTypeRange},
		}
	}
	input := dynamodb.CreateTableInput{
		BillingMode:          types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{binaryAttr("a"), binaryAttr("b")},
		KeySchema:            key("a", "b"),
	}
	if *tableKind == "gsi" {
		input.AttributeDefinitions = append(input.AttributeDefinitions,
			binaryAttr("h"), binaryAttr("m"), binaryAttr("q"), binaryAttr("u"))
		all := &types.Projection{ProjectionType: types.ProjectionTypeAll}
		input.GlobalSecondaryIndexes = []types.GlobalSecondaryIndex{
			{IndexName: aws.String("by-h-m"), KeySchema: key("h", "m"), Projection: all},
			{IndexName: aws.String("by-q-u"), KeySchema: key("q", "u"), Projection: all},
		}
	}
	var suffix [4]byte
	_, _ = rand.Read(suffix[:])
	table := fmt.Sprintf("write-load-%x", suffix)
	input.TableName = aws.String(table)
	if _, err := client.CreateTable(ctx, &input); err != nil {
		fail("create table: %v", err)
	}
	if err := dynamodb.NewTableExistsWaiter(client).Wait(ctx, &dynamodb.DescribeTableInput{TableName: &table}, time.Minute); err != nil {
		fail("wait for table: %v", err)
	}
	defer func() {
		_, _ = client.DeleteTable(context.Background(), &dynamodb.DeleteTableInput{TableName: &table})
	}()

	value := make([]byte, *valueBytes)
	_, _ = rand.Read(value)
	condition := "attribute_not_exists(#pk)"
	names := map[string]string{"#pk": "a"}

	var sequence atomic.Uint64
	write := func(ctx context.Context) error {
		var pk [16]byte
		_, _ = rand.Read(pk[:8])
		binary.BigEndian.PutUint64(pk[8:], sequence.Add(1))
		item := map[string]types.AttributeValue{
			"a": &types.AttributeValueMemberB{Value: pk[:]},
			"b": &types.AttributeValueMemberB{Value: []byte{0}},
			"v": &types.AttributeValueMemberB{Value: value},
		}
		if *tableKind == "gsi" {
			item["h"] = &types.AttributeValueMemberB{Value: pk[:4]}
			item["m"] = &types.AttributeValueMemberB{Value: pk[:]}
			item["q"] = &types.AttributeValueMemberB{Value: pk[4:8]}
			item["u"] = &types.AttributeValueMemberB{Value: pk[:]}
		}
		put := &dynamodb.PutItemInput{TableName: &table, Item: item}
		if *op == "put-new" {
			put.ConditionExpression = &condition
			put.ExpressionAttributeNames = names
		}
		_, err := client.PutItem(ctx, put)
		return err
	}

	fmt.Printf("endpoint %s  table %s (%s)  op %s  value %d bytes  %v per level\n\n",
		*endpoint, table, *tableKind, *op, *valueBytes, *duration)
	fmt.Printf("%11s %10s %10s %10s %10s %10s %8s\n", "concurrency", "ops/s", "avg ms", "p50 ms", "p99 ms", "max ms", "errors")
	for _, n := range concurrency {
		// Warm the connections, so that the step does not time TLS handshakes.
		var warm sync.WaitGroup
		for range n {
			warm.Go(func() { _ = write(ctx) })
		}
		warm.Wait()

		stepCtx, cancel := context.WithTimeout(ctx, *duration)
		latencies := make([][]time.Duration, n)
		var errors atomic.Int64
		var firstErr atomic.Pointer[error]
		var wg sync.WaitGroup
		start := time.Now()
		for w := range n {
			wg.Go(func() {
				for stepCtx.Err() == nil {
					t0 := time.Now()
					err := write(stepCtx)
					if stepCtx.Err() != nil {
						return
					}
					if err != nil {
						errors.Add(1)
						firstErr.CompareAndSwap(nil, &err)
						continue
					}
					latencies[w] = append(latencies[w], time.Since(t0))
				}
			})
		}
		wg.Wait()
		elapsed := time.Since(start)
		cancel()

		var all []time.Duration
		var sum time.Duration
		for _, l := range latencies {
			all = append(all, l...)
			for _, d := range l {
				sum += d
			}
		}
		slices.Sort(all)
		ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
		if len(all) == 0 {
			fmt.Printf("%11d %10s %10s %10s %10s %10s %8d\n", n, "-", "-", "-", "-", "-", errors.Load())
		} else {
			fmt.Printf("%11d %10.0f %10.2f %10.2f %10.2f %10.2f %8d\n",
				n,
				float64(len(all))/elapsed.Seconds(),
				ms(sum/time.Duration(len(all))),
				ms(all[len(all)/2]),
				ms(all[len(all)*99/100]),
				ms(all[len(all)-1]),
				errors.Load())
		}
		if err := firstErr.Load(); err != nil {
			fmt.Printf("            first error: %v\n", *err)
		}
	}
}
