// relayqueue ingests newline-delimited sensor events and runs a durable local worker.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"relayqueue/internal/queue"
)

func run(args []string, input io.Reader, output io.Writer) error {
	fs := flag.NewFlagSet("relayqueue", flag.ContinueOnError)
	path := fs.String("db", "relayqueue.sqlite", "local database file")
	ttl := fs.Duration("lease", 10*time.Second, "worker lease duration")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("usage: relayqueue [-db file] [-lease 10s] ingest|drain|status|totals")
	}
	cmd := fs.Arg(0)
	if cmd != "ingest" && cmd != "drain" && cmd != "status" && cmd != "totals" {
		return fmt.Errorf("unknown command %q", cmd)
	}
	var events []queue.Event
	if cmd == "ingest" {
		scanner := bufio.NewScanner(input)
		for line := 1; scanner.Scan(); line++ {
			var event queue.Event
			if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
				return fmt.Errorf("line %d: %w", line, err)
			}
			events = append(events, event)
			if len(events) > 10000 {
				return errors.New("ingest accepts at most 10000 events per transaction")
			}
		}
		if err := scanner.Err(); err != nil {
			return err
		}
	}
	store, err := queue.Open(*path)
	if err != nil {
		return err
	}
	defer store.Close()
	ctx := context.Background()
	switch cmd {
	case "totals":
		counts, err := store.Totals(ctx)
		if err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(counts)
	case "ingest":
		if err := store.Enqueue(ctx, events); err != nil {
			return err
		}
	case "drain":
		for {
			err := store.ProcessOne(ctx, *ttl)
			if errors.Is(err, queue.ErrEmpty) {
				break
			}
			if errors.Is(err, queue.ErrStale) {
				return fmt.Errorf("%w: rerun drain with a longer lease", err)
			}
			if err != nil {
				return err
			}
		}
	}
	v, err := store.Status(ctx)
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(v)
}
func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
