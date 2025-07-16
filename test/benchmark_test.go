package test

import (
	"context"
	"testing"

	"github.com/seafileltd/dtable-db/cmd/dtable-db/service"
	"github.com/seafileltd/dtable-db/engine/optimizer"
	"github.com/seafileltd/dtable-db/engine/parser"
	bm "github.com/seafileltd/dtable-db/storage/basemanager"
)

var benchdata = map[string]string{
	"benchmark":    "cdc2c2ee-2de2-4e12-baf6-dac6f6e4ed99",
	"duckdb_bench": "e6b68648-60a5-4d41-971c-653b1e103305",
}

// BenchmarkSQL is a benchmark test for the SQL query. It runs a few queries
// and reports the query time. To run the benchmark, use following command:
//
//	go test -bench . -run BenchmarkSQL
//
// The output of the benchmark contains a time field (e.g. 146802 ns/op) which
// measures the execution time of runQuery() function inside loop. The function
// is the main part of SQL execution, and its execution time is highly related
// to data volume and query complexity. A simple query against a tiny table
// should take no more than 0.5 ms. Thus this provides a good indication of the
// performance of SQL execution.
func BenchmarkSQL(tb *testing.B) {
	if err := initBMBase(benchdata); err != nil {
		tb.Fatal(err)
	}
	tb.Run("benchmark_1", benchmark_1)
	tb.Run("benchmark_2", benchmark_2)
	tb.Run("benchmark_3", benchmark_3)
	tb.Run("benchmark_4", benchmark_4)
}

func benchmark_1(tb *testing.B) {
	// for basic query
	req := &service.QueryRequest{
		Sql: "SELECT * FROM bench_table LIMIT 1000;",
	}
	uuid := benchdata["benchmark"]

	kvBase, err := bm.GetBase(uuid, false)
	if err != nil {
		tb.Error(err)
	}
	defer kvBase.Close(false)

	bases := optimizer.NewBases()
	bases.KV[uuid] = kvBase

	node, err := parser.Parse(req.Sql)
	if err != nil {
		tb.Error(err)
	}
	req.Node = node

	for i := 0; i < tb.N; i++ {
		_, _, _, err := service.RunQuery(context.Background(), bases, "", "", req, false, nil)
		if err != nil {
			tb.Error(err)
		}
	}
}

func benchmark_2(tb *testing.B) {
	// for table scan query
	req := &service.QueryRequest{
		Sql: "SELECT * FROM bench_table WHERE image IS NOT NULL;",
	}
	uuid := benchdata["benchmark"]

	kvBase, err := bm.GetBase(uuid, false)
	if err != nil {
		tb.Error(err)
	}
	defer kvBase.Close(false)

	bases := optimizer.NewBases()
	bases.KV[uuid] = kvBase

	node, err := parser.Parse(req.Sql)
	if err != nil {
		tb.Error(err)
	}
	req.Node = node

	for i := 0; i < tb.N; i++ {
		_, _, _, err := service.RunQuery(context.Background(), bases, "", "", req, false, nil)
		if err != nil {
			tb.Error(err)
		}
	}
}

func benchmark_3(tb *testing.B) {
	// for index scan query
	req := &service.QueryRequest{
		Sql: "SELECT * FROM bench_table WHERE date > '2021-12-01';",
	}
	uuid := benchdata["benchmark"]

	kvBase, err := bm.GetBase(uuid, false)
	if err != nil {
		tb.Error(err)
	}
	defer kvBase.Close(false)

	bases := optimizer.NewBases()
	bases.KV[uuid] = kvBase

	node, err := parser.Parse(req.Sql)
	if err != nil {
		tb.Error(err)
	}
	req.Node = node

	for i := 0; i < tb.N; i++ {
		_, _, _, err := service.RunQuery(context.Background(), bases, "", "", req, false, nil)
		if err != nil {
			tb.Error(err)
		}
	}
}

func benchmark_4(tb *testing.B) {
	// for grouping and sorting
	req := &service.QueryRequest{
		Sql: "SELECT ISOMONTH(`date`), count(*) FROM bench_table GROUP BY ISOMONTH(`date`) ORDER BY ISOMONTH(`date`);",
	}
	uuid := benchdata["benchmark"]

	kvBase, err := bm.GetBase(uuid, false)
	if err != nil {
		tb.Error(err)
	}
	defer kvBase.Close(false)

	bases := optimizer.NewBases()
	bases.KV[uuid] = kvBase

	node, err := parser.Parse(req.Sql)
	if err != nil {
		tb.Error(err)
	}
	req.Node = node

	for i := 0; i < tb.N; i++ {
		_, _, _, err := service.RunQuery(context.Background(), bases, "", "", req, false, nil)
		if err != nil {
			tb.Error(err)
		}
	}
}
