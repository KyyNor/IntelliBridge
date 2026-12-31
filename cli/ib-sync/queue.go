package main

import (
	"bufio"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"
	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
	_ "modernc.org/sqlite"
)

type task struct {
	ID         int64
	DatabaseID string
	Table      string
	Where      string
	Mode       string
	Status     string
	Created    string
	Started    string
	Finished   string
}

func (t task) logPath(dir string) string {
	return filepath.Join(dir, "logs", fmt.Sprintf("%d.log", t.ID))
}

func privateDir(path string) error {
	if err := os.MkdirAll(path, 0700); err != nil {
		return err
	}
	stat, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !stat.IsDir() || stat.Mode().Perm() != 0700 {
		return fmt.Errorf("%s must be a directory with mode 0700", path)
	}
	return nil
}

func openPrivate(path string) (*os.File, error) {
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_CREAT|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0600)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), path)
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		f.Close()
		return nil, fmt.Errorf("%s must be a regular file with mode 0600", path)
	}
	return f, nil
}

func lock(dir, name string, nonblocking bool) (*os.File, error) {
	f, err := openPrivate(filepath.Join(dir, name))
	if err != nil {
		return nil, err
	}
	mode := unix.LOCK_EX
	if nonblocking {
		mode |= unix.LOCK_NB
	}
	for {
		err = unix.Flock(int(f.Fd()), mode)
		if !errors.Is(err, unix.EINTR) {
			break
		}
	}
	if err != nil {
		f.Close()
		if nonblocking && errors.Is(err, unix.EWOULDBLOCK) {
			return nil, nil
		}
		return nil, err
	}
	return f, nil
}

func openQueue(dir string) (*sql.DB, error) {
	f, err := openPrivate(filepath.Join(dir, "queue.sqlite"))
	if err != nil {
		return nil, err
	}
	f.Close()
	dsn := url.URL{Scheme: "file", Path: filepath.Join(dir, "queue.sqlite"),
		RawQuery: "_pragma=busy_timeout%285000%29&_txlock=immediate"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS tasks (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		database_id TEXT NOT NULL, table_name TEXT NOT NULL, where_sql TEXT NOT NULL,
		mode TEXT NOT NULL, status TEXT NOT NULL, created TEXT NOT NULL,
		started TEXT NOT NULL DEFAULT '', finished TEXT NOT NULL DEFAULT ''
	)`)
	if err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func tasksByStatus(db *sql.DB, state string) ([]task, error) {
	rows, err := db.Query(`SELECT id, database_id, table_name, where_sql, mode, status, created, started, finished
		FROM tasks WHERE ? = '' OR status = ? ORDER BY id`, state, state)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tasks []task
	for rows.Next() {
		var t task
		if err := rows.Scan(&t.ID, &t.DatabaseID, &t.Table, &t.Where, &t.Mode, &t.Status,
			&t.Created, &t.Started, &t.Finished); err != nil {
			return nil, err
		}
		tasks = append(tasks, t)
	}
	return tasks, rows.Err()
}

func listTasks(db *sql.DB, dir string, output *bufio.Writer) error {
	tasks, err := tasksByStatus(db, "")
	if err != nil {
		return err
	}
	return printTasks(output, dir, tasks)
}

func timestamp() string { return time.Now().UTC().Format(time.RFC3339Nano) }

func appendLog(path string) (*os.File, error) {
	f, err := openPrivate(path)
	if err != nil {
		return nil, err
	}
	if _, err := f.Seek(0, 2); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func submit(dir string, t task) (string, error) {
	gate, err := lock(dir, "submit.lock", false)
	if err != nil {
		return "", err
	}
	defer gate.Close()
	if _, err := loadSettings(dir); err != nil {
		return "", err
	}
	for _, child := range []string{"logs", "work"} {
		if err := privateDir(filepath.Join(dir, child)); err != nil {
			return "", err
		}
	}
	db, err := openQueue(dir)
	if err != nil {
		return "", err
	}
	defer db.Close()
	tx, err := db.Begin()
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	result, err := tx.Exec(`INSERT INTO tasks (database_id, table_name, where_sql, mode, status, created)
		VALUES (?, ?, ?, ?, 'queued', ?)`, t.DatabaseID, t.Table, t.Where, t.Mode, timestamp())
	if err != nil {
		return "", err
	}
	t.ID, err = result.LastInsertId()
	if err != nil {
		return "", err
	}
	path := t.logPath(dir)
	f, err := appendLog(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	logger := log.New(f, "", log.LstdFlags|log.LUTC)
	if _, err := fmt.Fprintf(f, "%s queued %s.%s mode=%s\n", timestamp(), t.DatabaseID, t.Table, t.Mode); err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	if err := startWorker(dir); err != nil {
		logger.Print("failed to start detached worker")
		if updateErr := finishTask(db, t.ID, "failed"); updateErr != nil {
			return "", updateErr
		}
		return "", fmt.Errorf("cannot start detached worker (log %s)", path)
	}
	return path, nil
}

func startWorker(dir string) error {
	lease, err := lock(dir, "worker.lock", true)
	if err != nil || lease == nil {
		return err
	}
	// Closing the parent's copy leaves the child's duplicated descriptor locked.
	defer lease.Close()
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	out, err := os.OpenFile(filepath.Join(dir, "worker.log"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0600)
	if err != nil {
		return err
	}
	defer out.Close()
	cmd := exec.Command(executable, "_worker")
	cmd.Dir = dir
	cmd.Stdout, cmd.Stderr = out, out
	cmd.SysProcAttr = &unix.SysProcAttr{Setsid: true}
	cmd.ExtraFiles = []*os.File{lease}
	if err := cmd.Start(); err != nil {
		return err
	}
	// Start succeeded and fd 3 holds the lease even before the child executes Go.
	_ = cmd.Process.Release()
	return nil
}

func finishTask(db *sql.DB, id int64, status string) error {
	_, err := db.Exec("UPDATE tasks SET status = ?, finished = ? WHERE id = ?", status, timestamp(), id)
	return err
}

func claim(db *sql.DB, id int64) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.Exec("UPDATE tasks SET status = 'running', started = ? WHERE id = ? AND status = 'queued'",
		timestamp(), id)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return errors.New("could not claim queued task")
	}
	return tx.Commit()
}

func recoverQueue(db *sql.DB, dir string) error {
	running, err := tasksByStatus(db, "running")
	if err != nil {
		return err
	}
	for _, job := range running {
		f, err := appendLog(job.logPath(dir))
		if err == nil {
			log.New(f, "", log.LstdFlags|log.LUTC).Print("failed: worker exited during the task, submit again to resync")
			f.Close()
		}
		if err := finishTask(db, job.ID, "failed"); err != nil {
			return err
		}
	}
	work := filepath.Join(dir, "work")
	entries, err := os.ReadDir(work)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasPrefix(entry.Name(), "task-") &&
			strings.HasSuffix(entry.Name(), ".tsv.zst.part") {
			if err := os.Remove(filepath.Join(work, entry.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

type runningResult struct {
	id     int64
	key    string
	status string
}

type resolvedDatabase struct {
	ddl, schema, key string
}

func resolveDatabase(source sourceClient, job task) (resolvedDatabase, error) {
	ddl, err := source.schema(job.DatabaseID, "create_database", "")
	if err != nil {
		return resolvedDatabase{}, err
	}
	dbDDL, err := databaseDDL(ddl, parseAllVersions)
	if err != nil {
		return resolvedDatabase{}, err
	}
	schema := dbDDL.DBName.String()
	// Also serialize case and normalization variants that can name the same
	// table on case-insensitive target filesystems.
	fold := cases.Fold()
	key := fold.String(norm.NFC.String(schema)) + "\x00" + fold.String(norm.NFC.String(job.Table))
	return resolvedDatabase{ddl, schema, key}, nil
}

func runWorker(dir string) error {
	lease := os.NewFile(3, filepath.Join(dir, "worker.lock"))
	if lease == nil {
		return errors.New("missing inherited worker lock")
	}
	defer lease.Close()
	info, err := lease.Stat()
	expected, statErr := os.Stat(lease.Name())
	if err != nil || statErr != nil || !os.SameFile(info, expected) ||
		unix.Flock(int(lease.Fd()), unix.LOCK_EX|unix.LOCK_NB) != nil {
		return errors.New("invalid inherited worker lock")
	}
	unix.CloseOnExec(int(lease.Fd()))
	cfg, err := loadSettings(dir)
	if err != nil {
		return err
	}
	db, err := openQueue(dir)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := recoverQueue(db, dir); err != nil {
		return err
	}
	source := newSource(cfg)
	target, err := targetDB(cfg)
	if err != nil {
		return err
	}
	defer target.Close()
	return runQueue(db, dir, lease, source, target)
}

func runQueue(db *sql.DB, dir string, lease *os.File, source sourceClient, target *sql.DB) error {
	active := make(map[string]bool)
	resolved := make(map[int64]resolvedDatabase)
	completed := make(chan runningResult, 2)
	finalize := func(result runningResult) error {
		delete(active, result.key)
		return finishTask(db, result.id, result.status)
	}
	for {
		select {
		case result := <-completed:
			if err := finalize(result); err != nil {
				return err
			}
		default:
		}
		if len(active) < 2 {
			queued, err := tasksByStatus(db, "queued")
			if err != nil {
				return err
			}
			started, err := schedule(db, dir, queued, source, target, active, resolved, completed)
			if err != nil {
				return err
			}
			if started {
				continue
			}
		}
		if len(active) > 0 {
			select {
			case result := <-completed:
				if err := finalize(result); err != nil {
					return err
				}
			case <-time.After(200 * time.Millisecond):
				// Look for concurrent submissions while there is a free slot.
			}
			continue
		}
		gate, err := lock(dir, "submit.lock", false)
		if err != nil {
			return err
		}
		var pending int
		err = db.QueryRow("SELECT count(*) FROM tasks WHERE status = 'queued'").Scan(&pending)
		if err == nil && pending == 0 {
			// Release before a new submitter can observe us as an idle worker.
			err = lease.Close()
		}
		gate.Close()
		if err != nil || pending == 0 {
			return err
		}
	}
}

func schedule(db *sql.DB, dir string, queued []task, source sourceClient, target *sql.DB,
	active map[string]bool, resolved map[int64]resolvedDatabase, completed chan<- runningResult) (bool, error) {
	for _, job := range queued {
		info, ok := resolved[job.ID]
		if !ok {
			var err error
			info, err = resolveDatabase(source, job)
			if err != nil {
				if f, logErr := appendLog(job.logPath(dir)); logErr == nil {
					log.New(f, "", log.LstdFlags|log.LUTC).Printf("failed: %v", err)
					f.Close()
				}
				if err := finishTask(db, job.ID, "failed"); err != nil {
					return false, err
				}
				continue
			}
			resolved[job.ID] = info
		}
		if active[info.key] {
			continue
		}
		if err := claim(db, job.ID); err != nil {
			return false, err
		}
		delete(resolved, job.ID)
		active[info.key] = true
		go func() {
			status := runTask(dir, job, source, target, info)
			completed <- runningResult{job.ID, info.key, status}
		}()
		return true, nil
	}
	return false, nil
}

func runTask(dir string, job task, source sourceClient, target *sql.DB, info resolvedDatabase) string {
	f, err := appendLog(job.logPath(dir))
	if err != nil {
		return "failed"
	}
	defer f.Close()
	logger := log.New(f, "", log.LstdFlags|log.LUTC)
	start := time.Now()
	logger.Print("running")
	if err := synchronize(dir, job, source, target, info.ddl, info.schema, logger); err != nil {
		logger.Printf("failed after %s: %v", time.Since(start).Round(time.Millisecond), err)
		return "failed"
	}
	logger.Printf("succeeded in %s", time.Since(start).Round(time.Millisecond))
	return "succeeded"
}
