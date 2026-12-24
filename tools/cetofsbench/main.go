// Copyright 2025 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

// Command cetofsbench runs the four issue #44 CETOFS workloads (npm-ci,
// checkout-5000, git-status, go-build) across plain-nvme, vfs-baseline, and
// vfs-cetofs, printing request-per-operation tables and optional CSV output.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"hanzo.ai/vfs/pkg/cetofs"
)

func main() {
	csvOut := flag.String("csv", "", "optional path to write RFC 4180 CSV results")
	flag.Parse()

	cfg := cetofs.DefaultBenchConfig()
	rows, err := cetofs.RunAllWorkloads(context.Background(), cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cetofsbench: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("| Workload | Mode | AppOps | Elapsed (ms) | FUSE->VFS Ops | Ops/AppOp | VFS->Store Ops | Store/AppOp | GetRange | Coalesceable | Get->CondPut | Boundary p95 (us) | Store p95 (us) |")
	fmt.Println("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
	for _, r := range rows {
		fmt.Printf("| %s | %s | %d | %.2f | %d | %.3f | %d | %.3f | %d | %d | %d | %.2f | %.2f |\n",
			r.Workload, r.Mode, r.AppOps, float64(r.Elapsed.Microseconds())/1000.0,
			r.Boundary.TotalOps(), r.BoundaryPerAppOp(),
			r.Store.TotalOps(), r.StorePerAppOp(),
			r.Store.GetRange, r.Store.CoalesceableRange, r.Store.GetBeforeCondPut,
			r.Boundary.Latency.P95, r.Store.Latency.P95,
		)
	}

	if *csvOut != "" {
		f, err := os.Create(*csvOut)
		if err != nil {
			fmt.Fprintf(os.Stderr, "cetofsbench: create %s: %v\n", *csvOut, err)
			os.Exit(1)
		}
		if err := cetofs.WriteCSV(f, rows); err != nil {
			_ = f.Close()
			fmt.Fprintf(os.Stderr, "cetofsbench: write csv: %v\n", err)
			os.Exit(1)
		}
		if err := f.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "cetofsbench: close csv: %v\n", err)
			os.Exit(1)
		}
	}
}
