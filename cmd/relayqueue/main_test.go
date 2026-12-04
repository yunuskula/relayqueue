package main

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
)

func TestCLIReplayAndTotals(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.sqlite")
	call := func(action, body string) (map[string]int, error) {
		var output bytes.Buffer
		err := run([]string{"-db", path, action}, strings.NewReader(body), &output)
		if err != nil {
			return nil, err
		}
		var v map[string]int
		err = json.NewDecoder(&output).Decode(&v)
		return v, err
	}
	input := "{\"id\":\"r1\",\"sensor\":\"north\"}\n{\"id\":\"r2\",\"sensor\":\"north\"}\n"
	for i := 0; i < 2; i++ {
		st, err := call("ingest", input)
		if err != nil || st["jobs"] != 2 {
			t.Fatal(st, err)
		}
	}
	if _, err := call("ingest", "{\"id\":\"r3\",\"sensor\":\"north\"}\ninvalid\n"); err == nil {
		t.Fatal("accepted broken batch")
	}
	st, err := call("drain", "")
	if err != nil || st["done"] != 2 || st["deliveries"] != 2 {
		t.Fatal(st, err)
	}
	totals, err := call("totals", "")
	if err != nil || len(totals) != 1 || totals["north"] != 2 {
		t.Fatal(totals, err)
	}
}
