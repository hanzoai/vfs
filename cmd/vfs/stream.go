// Copyright 2026 Hanzo AI Inc. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/spf13/cobra"

	"hanzo.ai/vfs/pkg/backend"
	"hanzo.ai/vfs/pkg/stream"
)

func registerStreamCommand(ctx context.Context, stdin io.Reader, stdout io.Writer, backendURL *string, round *uint64) *cobra.Command {
	var (
		org                 string
		service             string
		source              string
		seal                bool
		compress            bool
		quarantineDivergent bool
	)

	openStream := func() (*stream.Store, backend.Backend, error) {
		if *backendURL == "" {
			return nil, nil, errors.New("--backend is required")
		}
		be, err := backend.Open(ctx, *backendURL)
		if err != nil {
			return nil, nil, err
		}
		var c stream.Cipher
		if seal {
			vc, err := stdinKeys{stdin}.Cipher(ctx)
			if err != nil {
				_ = be.Close()
				return nil, nil, err
			}
			c = vc
		}
		s, err := stream.NewStore(stream.Config{
			Backend: be,
			Org:     org,
			Service: service,
			Source:  source,
			Cipher:  c,
		})
		if err != nil {
			_ = be.Close()
			return nil, nil, err
		}
		return s, be, nil
	}

	streamCmd := &cobra.Command{
		Use:   "stream",
		Short: "HIP-0107 unified streaming replication and backup over VFS -> S3",
	}
	streamCmd.PersistentFlags().StringVar(&org, "org", "hanzo", "tenant org namespace")
	streamCmd.PersistentFlags().StringVar(&service, "service", "", "service name (e.g. sql, iam, kv, base)")
	streamCmd.PersistentFlags().StringVar(&source, "source", "pg-wal", "stream source (pg-wal, sqlite-wal, zapdb-log, generic-log)")
	streamCmd.PersistentFlags().BoolVar(&seal, "seal", false, "seal/open stream chunks with the PQ volume key piped on stdin")
	streamCmd.PersistentFlags().BoolVar(&compress, "compress", true, "gzip-compress segments before storing")

	archiveCmd := &cobra.Command{
		Use:   "archive <segment-name> <src-file>",
		Short: "Archive one WAL segment or stream file into the deduplicated VFS store",
		Args:  cobra.ExactArgs(2),
		RunE: func(_ *cobra.Command, cmdArgs []string) error {
			s, be, err := openStream()
			if err != nil {
				return err
			}
			defer func() { _ = be.Close() }()

			f, err := os.Open(cmdArgs[1])
			if err != nil {
				return err
			}
			defer func() { _ = f.Close() }()

			res, err := s.ArchiveSegment(ctx, cmdArgs[0], f, stream.ArchiveOptions{
				Compress:            compress,
				QuarantineDivergent: quarantineDivergent,
				Round:               *round,
			})
			if err != nil {
				return err
			}
			enc := json.NewEncoder(stdout)
			enc.SetIndent("", "  ")
			return enc.Encode(res)
		},
	}
	archiveCmd.Flags().BoolVar(&quarantineDivergent, "quarantine-divergent", false, "quarantine divergent segment bytes instead of failing closed")

	restoreCmd := &cobra.Command{
		Use:   "restore <segment-name> <dst-file>",
		Short: "Restore and verify one segment atomically to <dst-file>",
		Args:  cobra.ExactArgs(2),
		RunE: func(_ *cobra.Command, cmdArgs []string) error {
			s, be, err := openStream()
			if err != nil {
				return err
			}
			defer func() { _ = be.Close() }()

			dst := cmdArgs[1]
			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				return err
			}
			tmp, err := os.CreateTemp(filepath.Dir(dst), ".vfs-stream-*")
			if err != nil {
				return err
			}
			tmpName := tmp.Name()
			defer func() { _ = os.Remove(tmpName) }()

			m, err := s.RestoreSegment(ctx, cmdArgs[0], tmp)
			if err != nil {
				_ = tmp.Close()
				return err
			}
			if err := tmp.Sync(); err != nil {
				_ = tmp.Close()
				return err
			}
			if err := tmp.Close(); err != nil {
				return err
			}
			if err := os.Rename(tmpName, dst); err != nil {
				return err
			}
			fmt.Fprintf(stdout, "%s\t%d\t%s\n", m.Name, m.RawSize, m.RawBLAKE3)
			return nil
		},
	}

	listCmd := &cobra.Command{
		Use:   "list",
		Short: "List archived segments in ascending order",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			s, be, err := openStream()
			if err != nil {
				return err
			}
			defer func() { _ = be.Close() }()

			names, err := s.ListSegments(ctx)
			if err != nil {
				return err
			}
			for _, n := range names {
				fmt.Fprintln(stdout, n)
			}
			return nil
		},
	}

	statusCmd := &cobra.Command{
		Use:   "status",
		Short: "Print the stream cursor (latest segment, totals, round)",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			s, be, err := openStream()
			if err != nil {
				return err
			}
			defer func() { _ = be.Close() }()

			st, err := s.Status(ctx)
			if err != nil {
				return err
			}
			enc := json.NewEncoder(stdout)
			enc.SetIndent("", "  ")
			return enc.Encode(st)
		},
	}

	streamCmd.AddCommand(archiveCmd, restoreCmd, listCmd, statusCmd)
	return streamCmd
}
