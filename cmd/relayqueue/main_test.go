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
	if st, err := call("ingest", `{"ID":"r1","Sensor":"north","context":{"id":"ignored"}}`+"\n"); err != nil || st["jobs"] != 2 {
		t.Fatal(st, err)
	}
	if _, err := call("ingest", `{"id":"r3","sensor":"north"} {}`+"\n"); err == nil {
		t.Fatal("accepted multiple objects on the same line")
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

func TestAmbiguousEventFieldsRejectWholeBatch(t *testing.T) {
	for _, line := range []string{
		`{"id":"first","id":"second","sensor":"north"}`,
		`{"id":"first","sensor":"north","SENSOR":"south"}`,
		`{"id":"first","i\u0064":"second","sensor":"north"}`,
	} {
		t.Run(line, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "queue.sqlite")
			input := "{\"id\":\"valid\",\"sensor\":\"north\"}\n" + line + "\n"
			err := run([]string{"-db", path, "ingest"}, strings.NewReader(input), &bytes.Buffer{})
			if err == nil || !strings.Contains(err.Error(), "line 2: duplicate") {
				t.Fatalf("expected duplicate-field error, got %v", err)
			}
			var output bytes.Buffer
			if err := run([]string{"-db", path, "status"}, strings.NewReader(""), &output); err != nil {
				t.Fatal(err)
			}
			var status map[string]int
			if err := json.Unmarshal(output.Bytes(), &status); err != nil || status["jobs"] != 0 {
				t.Fatal(status, err)
			}
		})
	}
}
