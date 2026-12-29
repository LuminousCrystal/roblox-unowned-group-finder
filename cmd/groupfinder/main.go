package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/LuminousCrystal/roblox-unowned-group-finder/internal/config"
	"github.com/LuminousCrystal/roblox-unowned-group-finder/internal/scanner"
	"github.com/LuminousCrystal/roblox-unowned-group-finder/internal/storage"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	cfg, err := config.ParseFlags(args)
	if err != nil {
		return err
	}

	outDir, err := cfg.ResolveOutDir()
	if err != nil {
		return err
	}
	hitsPath := filepath.Join(outDir, "hits.jsonl")
	csvPath := filepath.Join(outDir, "hits.csv")

	store, err := storage.Open(hitsPath)
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer store.Close()

	sc, err := scanner.New(cfg, store)
	if err != nil {
		return fmt.Errorf("scanner init: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	var once sync.Once
	go func() {
		<-sigCh
		once.Do(cancel)
		signal.Ignore(os.Interrupt, syscall.SIGTERM)
	}()
	defer func() {
		signal.Stop(sigCh)
		cancel()
	}()

	fmt.Printf("groupfinder: range=[%d..%d] mode=%s workers=%d out=%s\n",
		cfg.Start, cfg.End, cfg.Mode, cfg.Workers, outDir)

	runErr := sc.Run(ctx)

	if err := store.ExportCSV(csvPath); err != nil {
		fmt.Fprintln(os.Stderr, "csv export failed:", err)
	} else {
		fmt.Println("csv exported:", csvPath)
	}

	scanned, matched, errs := sc.Stats()
	fmt.Printf("done: scanned=%d matched=%d errors=%d unique_total=%d\n",
		scanned, matched, errs, store.Count())

	if werr := sc.SendWebhook(context.Background()); werr != nil {
		fmt.Fprintln(os.Stderr, "webhook failed:", werr)
	}

	if errors.Is(runErr, context.Canceled) {
		return nil // Ctrl+C is a normal stop
	}
	return runErr
}
