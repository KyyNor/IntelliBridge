package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestListUsesFixedHomeDirectory(t *testing.T) {
	home := t.TempDir()
	xdg := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", xdg)

	if err := run([]string{"list"}); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(home, ".config", "ib-sync")
	for path, mode := range map[string]os.FileMode{dir: 0700, filepath.Join(dir, "queue.sqlite"): 0600} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != mode {
			t.Errorf("%s has mode %o, want %o", path, info.Mode().Perm(), mode)
		}
	}
	for _, path := range []string{filepath.Join(home, ".ib-sync"), filepath.Join(xdg, "ib-sync")} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("expected %s to be absent, got %v", path, err)
		}
	}
}

func TestLegacyStateRequiresManualMigration(t *testing.T) {
	for _, name := range []string{"config.toml", "queue.sqlite"} {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			legacy := filepath.Join(home, ".ib-sync")
			if err := os.Mkdir(legacy, 0700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(legacy, name)
			if err := os.WriteFile(path, []byte("legacy fixture"), 0600); err != nil {
				t.Fatal(err)
			}

			for _, command := range []string{"list", "init", "source.table"} {
				err := run([]string{command})
				if err == nil || !strings.Contains(err.Error(), name) ||
					!strings.Contains(err.Error(), "~/.config/ib-sync") ||
					!strings.Contains(err.Error(), "wait for its worker to exit") {
					t.Errorf("%s should explain how to migrate %s, got %v", command, name, err)
				}
			}
			if _, err := os.Lstat(filepath.Join(home, ".config")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("expected the destination parent to be absent, got %v", err)
			}
			data, err := os.ReadFile(path)
			if err != nil || string(data) != "legacy fixture" {
				t.Fatalf("legacy file changed: %q (%v)", data, err)
			}
		})
	}
}
