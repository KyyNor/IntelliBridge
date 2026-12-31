package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"unicode"
	"unicode/utf8"

	"github.com/BurntSushi/toml"
	"golang.org/x/term"
)

type settings struct {
	IBURL         string `toml:"ib_url"`
	IBToken       string `toml:"ib_token"`
	MySQLNetwork  string `toml:"mysql_network"`
	MySQLAddress  string `toml:"mysql_address"`
	MySQLUser     string `toml:"mysql_user"`
	MySQLPassword string `toml:"mysql_password"`
	MySQLTLS      bool   `toml:"mysql_tls"`
}

func (s settings) validate() error {
	base, err := url.Parse(s.IBURL)
	if err != nil || (base.Scheme != "https" && base.Scheme != "http") ||
		base.Hostname() == "" || base.User != nil || base.RawQuery != "" || base.Fragment != "" {
		return errors.New("IB URL must be an HTTP(S) base URL without credentials, query or fragment")
	}
	if s.IBToken == "" || strings.ContainsAny(s.IBToken, " \t\r\n") || s.MySQLUser == "" {
		return errors.New("IB bearer token and target MySQL user are required")
	}
	switch s.MySQLNetwork {
	case "tcp":
		host, port, err := net.SplitHostPort(s.MySQLAddress)
		if err != nil || host == "" || port == "" {
			return errors.New("target MySQL TCP address must use host:port")
		}
	case "unix":
		if !filepath.IsAbs(s.MySQLAddress) || s.MySQLTLS {
			return errors.New("target MySQL Unix socket must be absolute and use local transport")
		}
	default:
		return errors.New("target MySQL network must be tcp or unix")
	}
	return nil
}

func loadSettings(dir string) (settings, error) {
	var s settings
	info, err := os.Lstat(filepath.Join(dir, "config.toml"))
	if err != nil {
		return s, errors.New("cannot read configuration, run ib-sync init")
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		return s, errors.New("config.toml must be a regular file with mode 0600")
	}
	if _, err := toml.DecodeFile(filepath.Join(dir, "config.toml"), &s); err != nil {
		return s, errors.New("invalid config.toml")
	}
	return s, s.validate()
}

func initSettings(dir string) error {
	fd := int(os.Stdin.Fd())
	if !term.IsTerminal(fd) {
		return errors.New("ib-sync init requires an interactive terminal")
	}
	state, err := term.MakeRaw(fd)
	if err != nil {
		return errors.New("cannot configure interactive terminal")
	}
	defer term.Restore(fd, state)
	terminal := term.NewTerminal(struct {
		io.Reader
		io.Writer
	}{os.Stdin, os.Stderr}, "")
	read := func(label string, secret bool) (string, error) {
		if secret {
			return terminal.ReadPassword(label + " ")
		}
		terminal.SetPrompt(label + " ")
		answer, err := terminal.ReadLine()
		return strings.TrimSpace(answer), err
	}
	var cfg settings
	for _, field := range []struct {
		label  string
		value  *string
		secret bool
	}{
		{"IB base URL", &cfg.IBURL, false},
		{"IB bearer token", &cfg.IBToken, true},
		{"Target MySQL network [tcp/unix, default tcp]", &cfg.MySQLNetwork, false},
		{"Target MySQL host:port or absolute socket path", &cfg.MySQLAddress, false},
		{"Target MySQL user", &cfg.MySQLUser, false},
		{"Target MySQL password", &cfg.MySQLPassword, true},
	} {
		answer, err := read(field.label, field.secret)
		if err != nil {
			return errors.New("could not read initialization input")
		}
		*field.value = answer
	}
	if cfg.MySQLNetwork == "" {
		cfg.MySQLNetwork = "tcp"
	}
	if cfg.MySQLNetwork == "tcp" {
		answer, err := read("Verify target MySQL TLS [Y/n]", false)
		if err != nil || (answer != "" && !strings.EqualFold(answer, "y") && !strings.EqualFold(answer, "n")) {
			return errors.New("answer y or n for MySQL TLS")
		}
		cfg.MySQLTLS = !strings.EqualFold(answer, "n")
	}
	if err := cfg.validate(); err != nil {
		return err
	}
	gate, err := lock(dir, "submit.lock", false)
	if err != nil {
		return err
	}
	defer gate.Close()
	lease, err := lock(dir, "worker.lock", true)
	if err != nil {
		return err
	}
	if lease == nil {
		return errors.New("wait for the sync queue to finish before changing its target")
	}
	defer lease.Close()
	db, err := openQueue(dir)
	if err != nil {
		return err
	}
	defer db.Close()
	var pending int
	if err := db.QueryRow("SELECT count(*) FROM tasks WHERE status = 'queued'").Scan(&pending); err != nil {
		return err
	}
	if pending != 0 {
		return errors.New("submit with the existing configuration to drain pending tasks before reinitializing")
	}
	f, err := os.CreateTemp(dir, "config-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = toml.NewEncoder(f).Encode(cfg)
	closeErr := f.Close()
	if err != nil || closeErr != nil {
		return errors.New("cannot write configuration")
	}
	return os.Rename(f.Name(), filepath.Join(dir, "config.toml"))
}

func parseTask(args []string) (task, error) {
	var t task
	t.DatabaseID, t.Table, _ = strings.Cut(args[0], ".")
	if !validName(t.DatabaseID, 256) || !validName(t.Table, 64) || strings.Contains(t.Table, ".") {
		return t, errors.New("expected database_id.table")
	}
	t.Mode = "overwrite"
	for i := 1; i < len(args); i++ {
		switch args[i] {
		case "--append":
			if t.Mode == "append" {
				return t, errors.New("duplicate --append")
			}
			t.Mode = "append"
		case "--where":
			if t.Where != "" || i+1 == len(args) || strings.TrimSpace(args[i+1]) == "" {
				return t, errors.New("--where requires one nonempty expression")
			}
			i++
			t.Where = args[i]
			if !utf8.ValidString(t.Where) || utf8.RuneCountInString(t.Where) > 8192 {
				return t, errors.New("invalid or oversized WHERE expression")
			}
		default:
			return t, errors.New("unknown argument")
		}
	}
	if t.Mode == "append" && t.Where == "" {
		return t, errors.New("--append requires --where")
	}
	return t, nil
}

func validName(name string, limit int) bool {
	return name != "" && utf8.ValidString(name) && utf8.RuneCountInString(name) <= limit &&
		strings.IndexFunc(name, unicode.IsControl) < 0
}

func checkLegacyState(home, dir string) error {
	legacy := filepath.Join(home, ".ib-sync")
	for _, name := range []string{"config.toml", "queue.sqlite"} {
		if _, err := os.Lstat(filepath.Join(dir, name)); err == nil {
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if _, err := os.Lstat(filepath.Join(legacy, name)); err == nil {
			return fmt.Errorf("found %s in ~/.ib-sync; drain the old queue with the previous ib-sync and wait for its worker to exit, then copy the old state to ~/.config/ib-sync (see docs/ib-sync.html)", name)
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func run(args []string) error {
	if len(args) == 0 || args[0] == "--help" || args[0] == "-h" {
		fmt.Println("ib-sync init | ib-sync list | ib-sync database_id.table [--where SQL] [--append]")
		return nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	dir, err := filepath.Abs(filepath.Join(home, ".config", "ib-sync"))
	if err != nil {
		return err
	}
	if args[0] != "_worker" {
		if err := checkLegacyState(home, dir); err != nil {
			return err
		}
	}
	if err := privateDir(dir); err != nil {
		return err
	}
	switch args[0] {
	case "init":
		if len(args) != 1 {
			return errors.New("init takes no arguments")
		}
		return initSettings(dir)
	case "list":
		if len(args) != 1 {
			return errors.New("list takes no arguments")
		}
		db, err := openQueue(dir)
		if err != nil {
			return err
		}
		defer db.Close()
		return listTasks(db, dir, bufio.NewWriter(os.Stdout))
	case "_worker":
		if len(args) != 1 {
			return errors.New("invalid worker invocation")
		}
		return runWorker(dir)
	default:
		t, err := parseTask(args)
		if err != nil {
			return err
		}
		path, err := submit(dir, t)
		if err == nil {
			fmt.Println(path)
		}
		return err
	}
}

func printTasks(w *bufio.Writer, dir string, tasks []task) error {
	tabs := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tabs, "ID\tTABLE\tMODE\tSTATUS\tQUEUED\tSTARTED\tFINISHED\tLOG")
	for _, t := range tasks {
		fmt.Fprintf(tabs, "%d\t%s.%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			t.ID, t.DatabaseID, t.Table, t.Mode, t.Status, t.Created, t.Started, t.Finished, t.logPath(dir))
	}
	if err := tabs.Flush(); err != nil {
		return err
	}
	return w.Flush()
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "ib-sync:", err)
		os.Exit(1)
	}
}
