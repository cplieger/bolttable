package snapshot

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOfflineKeyFileReachGoesToTheConfigsLogger(t *testing.T) {
	c := validConfig(t)
	createKey(t, c.KeyFile)
	if err := os.Chmod(c.KeyFile, 0o644); err != nil {
		t.Fatal(err)
	}
	var logged, stray bytes.Buffer
	c.Logger = slog.New(slog.NewJSONHandler(&logged, nil))
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&stray, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	openOffline(t, c)
	warned := 0
	for line := range strings.Lines(logged.String()) {
		var r map[string]any
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("a log line that is no JSON record: %q", line)
		}
		for k, v := range r {
			if s, ok := v.(string); ok && (strings.Contains(s, filepath.Dir(c.KeyFile)) || strings.Contains(s, filepath.Base(c.KeyFile))) {
				t.Errorf("the record's %s names the key file's path: %q", k, line)
			}
		}
		if r["msg"] == "sealed.file.reachable" && r["file"] == "key_file" {
			warned++
			if reach, _ := r["reach"].(string); r["level"] != "WARN" || reach == "" {
				t.Errorf("the key file's reach line %q, want a WARN naming its reach", line)
			}
		}
	}
	if warned != 1 {
		t.Errorf("%d key file reach warnings on OfflineConfig.Logger, want one:\n%s", warned, logged.String())
	}
	if stray.Len() != 0 {
		t.Errorf("lines on slog.Default, want each on OfflineConfig.Logger:\n%s", stray.String())
	}
}
