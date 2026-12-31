package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"vitess.io/vitess/go/vt/sqlparser"
)

type targetPlan struct {
	foldNames     bool
	schemaMissing bool
	tableMissing  bool
	differences   []string
	databaseSQL   string
}

func mysqlCode(err error, code uint16) bool {
	var mysqlErr *mysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == code
}

func targetError(stage string, err error) error {
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) {
		// Server messages can include row values, SQL and credentials.
		return fmt.Errorf("%s failed (MySQL error %d)", stage, mysqlErr.Number)
	}
	return fmt.Errorf("%s failed", stage)
}

func targetDB(cfg settings) (*sql.DB, error) {
	driver := mysql.NewConfig()
	driver.User, driver.Passwd = cfg.MySQLUser, cfg.MySQLPassword
	driver.Net, driver.Addr = cfg.MySQLNetwork, cfg.MySQLAddress
	driver.Timeout = 10 * time.Second
	driver.ReadTimeout = 30 * time.Minute
	driver.WriteTimeout = 30 * time.Minute
	driver.Logger = log.New(io.Discard, "", 0)
	driver.Collation = "utf8mb4_general_ci"
	driver.Params = map[string]string{
		"time_zone":             "'+00:00'",
		"sql_mode":              "'STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION'",
		"sql_quote_show_create": "1",
		"foreign_key_checks":    "1",
	}
	if cfg.MySQLTLS {
		driver.TLSConfig = "true"
	}
	connector, err := mysql.NewConnector(driver)
	if err != nil {
		return nil, errors.New("invalid target connection settings")
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(2)
	return db, nil
}

func planTarget(ctx context.Context, conn *sql.Conn, dbDDL, tableSQL, schema, table string,
	def tableDefinition) (targetPlan, error) {
	var plan targetPlan
	var version string
	var folded int
	if err := conn.QueryRowContext(ctx, "SELECT VERSION(), @@lower_case_table_names").Scan(&version, &folded); err != nil {
		return plan, targetError("read target capabilities", err)
	}
	plan.foldNames = folded != 0
	compatible, err := tableDDL(tableSQL, version, table, false)
	if err != nil || len(differences(def, compatible)) != 0 {
		return plan, errors.New("target version cannot represent the source table DDL")
	}
	database, err := databaseDDL(dbDDL, parseAllVersions)
	if err != nil {
		return plan, err
	}
	supported, err := databaseDDL(dbDDL, version)
	if err != nil || sqlparser.CanonicalString(database) != sqlparser.CanonicalString(supported) {
		return plan, errors.New("target version cannot represent the source database DDL")
	}
	database.IfNotExists = true // Different tables can create the same missing schema.
	plan.databaseSQL = sqlparser.String(database)

	var name, ddl string
	switch err := conn.QueryRowContext(ctx, "SHOW CREATE DATABASE "+quote(schema)).Scan(&name, &ddl); {
	case mysqlCode(err, 1049):
		plan.schemaMissing, plan.tableMissing = true, true
		return plan, nil
	case err != nil:
		return plan, targetError("inspect target database", err)
	}
	qualified := quote(schema) + "." + quote(table)
	switch err := conn.QueryRowContext(ctx, "SHOW CREATE TABLE "+qualified).Scan(&name, &ddl); {
	case mysqlCode(err, 1146):
		plan.tableMissing = true
	case err != nil:
		return plan, targetError("inspect target base table", err)
	default:
		destination, err := tableDDL(ddl, version, table, folded != 0)
		if err != nil {
			return plan, errors.New("target table DDL could not be safely compared")
		}
		plan.differences = differences(def, destination)
	}
	return plan, nil
}

type mysqlSession interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

var errRestoreSQLMode = errors.New("could not restore target session SQL mode")

func loadData(ctx context.Context, session mysqlSession, qualified string, a artifact, logger *log.Logger) (loadErr error) {
	decoder, err := a.decoder()
	if err != nil {
		return errors.New("cannot reopen verified artifact")
	}
	defer decoder.Close()
	name := fmt.Sprintf("ib_sync_%x", randBytes())
	readerCalls := 0
	mysql.RegisterReaderHandler(name, func() io.Reader {
		readerCalls++
		if readerCalls != 1 {
			return nil
		}
		return decoder
	})
	defer mysql.DeregisterReaderHandler(name)
	fields := make([]string, 0, len(a.Columns))
	var assignments []string
	for i, col := range a.Columns {
		field := quote(col.Name)
		if col.Hex {
			variable := fmt.Sprintf("@ib_hex_%d", i)
			assignments = append(assignments, field+" = UNHEX("+variable+")")
			field = variable
		}
		fields = append(fields, field)
	}
	query := "LOAD DATA LOCAL INFILE 'Reader::" + name + "' INTO TABLE " + qualified +
		" CHARACTER SET utf8mb4 FIELDS TERMINATED BY '\\t' ESCAPED BY '\\\\'" +
		" LINES TERMINATED BY '\\n' (" + strings.Join(fields, ", ") + ")"
	if len(assignments) != 0 {
		query += " SET " + strings.Join(assignments, ", ")
	}
	const preserveZero = "NO_AUTO_VALUE_ON_ZERO"
	var originalMode string
	if err := session.QueryRowContext(ctx, "SELECT @@SESSION.sql_mode").Scan(&originalMode); err != nil {
		return targetError("read target session SQL mode", err)
	}
	modes := strings.Split(originalMode, ",")
	if !slices.Contains(modes, preserveZero) {
		if originalMode == "" {
			modes = nil
		}
		defer func() {
			restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if _, err := session.ExecContext(restoreCtx, "SET SESSION sql_mode = ?", originalMode); err != nil {
				loadErr = errors.Join(loadErr, errRestoreSQLMode)
			}
		}()
		if _, err := session.ExecContext(ctx, "SET SESSION sql_mode = ?",
			strings.Join(append(modes, preserveZero), ",")); err != nil {
			return targetError("enable preservation of zero AUTO_INCREMENT values", err)
		}
	}
	result, err := session.ExecContext(ctx, query)
	if err != nil {
		return targetError("LOAD DATA", err)
	}
	var warnings int64
	if err := session.QueryRowContext(ctx, "SHOW COUNT(*) WARNINGS").Scan(&warnings); err != nil {
		return targetError("read LOAD DATA diagnostics", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return targetError("read LOAD DATA row count", err)
	}
	logger.Printf("LOAD DATA affected=%d expected=%d warnings=%d", affected, *a.Rows, warnings)
	if readerCalls != 1 || warnings != 0 || affected != *a.Rows {
		return errors.New("LOAD DATA did not import every row without warnings")
	}
	return nil
}

func randBytes() [16]byte {
	var b [16]byte
	rand.Read(b[:])
	return b
}

func checkAppendDelete(ctx context.Context, tx *sql.Tx, qualified, schema, table string, foldNames bool,
	source tableDefinition) error {
	// Hold a metadata lock through DELETE and LOAD so an ALTER cannot add a
	// self-referencing delete action after the check.
	rows, err := tx.QueryContext(ctx, "SELECT 1 FROM "+qualified+" LIMIT 0")
	if err != nil {
		return targetError("lock target table definition for append", err)
	}
	if err := rows.Close(); err != nil {
		return targetError("lock target table definition for append", err)
	}
	var name, ddl string
	if err := tx.QueryRowContext(ctx, "SHOW CREATE TABLE "+qualified).Scan(&name, &ddl); err != nil {
		return targetError("check target self-referencing foreign keys", err)
	}
	target, err := tableDDL(ddl, parseAllVersions, table, foldNames)
	if err != nil || len(differences(source, target)) != 0 {
		return errors.New("append refused: target definition changed or could not be verified")
	}
	sameName := func(a, b string) bool {
		return a == b || (foldNames && strings.EqualFold(a, b))
	}
	for _, constraint := range target.table.TableSpec.Constraints {
		fk, ok := constraint.Details.(*sqlparser.ForeignKeyDefinition)
		if !ok {
			continue
		}
		ref := fk.ReferenceDefinition
		if (ref.OnDelete == sqlparser.Cascade || ref.OnDelete == sqlparser.SetNull) &&
			sameName(ref.ReferencedTable.Name.String(), table) &&
			(ref.ReferencedTable.Qualifier.IsEmpty() || sameName(ref.ReferencedTable.Qualifier.String(), schema)) {
			return errors.New("append refused: a self-referencing ON DELETE CASCADE or SET NULL can change rows outside WHERE")
		}
	}
	return nil
}

func writeTarget(ctx context.Context, conn *sql.Conn, job task, plan targetPlan, def tableDefinition,
	schema, tableSQL, predicateSQL string, a artifact, logger *log.Logger) error {
	var enabled bool
	if err := conn.QueryRowContext(ctx, "SELECT @@GLOBAL.local_infile").Scan(&enabled); err != nil {
		return targetError("check LOCAL INFILE", err)
	}
	if !enabled {
		return errors.New("target LOCAL INFILE is disabled")
	}
	qualified := quote(schema) + "." + quote(job.Table)
	exec := func(stage, query string) error {
		logger.Print(stage)
		if _, err := conn.ExecContext(ctx, query); err != nil {
			return targetError(stage, err)
		}
		return nil
	}
	if plan.schemaMissing {
		if err := exec("CREATE DATABASE", plan.databaseSQL); err != nil {
			return err
		}
	}
	if plan.tableMissing || len(plan.differences) != 0 {
		if !plan.tableMissing {
			if err := exec("DROP TABLE (irreversible)", "DROP TABLE "+qualified); err != nil {
				return err
			}
		}
		if err := exec("USE target schema", "USE "+quote(schema)); err != nil {
			return err
		}
		if err := exec("CREATE TABLE", tableSQL); err != nil {
			return err
		}
		return loadData(ctx, conn, qualified, a, logger)
	}
	if job.Mode == "overwrite" {
		if err := exec("TRUNCATE TABLE (irreversible)", "TRUNCATE TABLE "+qualified); err != nil {
			return err
		}
		return loadData(ctx, conn, qualified, a, logger)
	}

	deleteSQL := "DELETE FROM " + qualified + " WHERE " + predicateSQL
	if def.engine != "innodb" {
		if err := exec("DELETE matching rows (nontransactional engine)", deleteSQL); err != nil {
			return err
		}
		return loadData(ctx, conn, qualified, a, logger)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return targetError("begin append transaction", err)
	}
	defer func() {
		if tx.Rollback() == nil {
			logger.Print("append transaction rolled back")
		}
	}()
	if err := checkAppendDelete(ctx, tx, qualified, schema, job.Table, plan.foldNames, def); err != nil {
		return err
	}
	logger.Print("DELETE matching rows in append transaction")
	result, err := tx.ExecContext(ctx, deleteSQL)
	if err != nil {
		return targetError("DELETE matching rows", err)
	}
	if count, err := result.RowsAffected(); err == nil {
		logger.Printf("DELETE affected=%d", count)
	}
	if err := loadData(ctx, tx, qualified, a, logger); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return targetError("commit append transaction", err)
	}
	logger.Print("append transaction committed")
	return nil
}

func synchronize(dir string, job task, source sourceClient, target *sql.DB, dbDDL, schema string,
	logger *log.Logger) error {
	tableSQL, err := source.schema(job.DatabaseID, "create_table", job.Table)
	if err != nil {
		return err
	}
	def, err := tableDDL(tableSQL, parseAllVersions, job.Table, false)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Hour)
	defer cancel()
	conn, err := target.Conn(ctx)
	if err != nil {
		return targetError("connect to fixed target", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "SET NAMES utf8mb4"); err != nil {
		return targetError("set target session character set", err)
	}
	plan, err := planTarget(ctx, conn, dbDDL, tableSQL, schema, job.Table, def)
	if err != nil {
		return err
	}
	switch {
	case plan.schemaMissing:
		logger.Print("target schema and table are missing")
	case plan.tableMissing:
		logger.Print("target table is missing")
	case len(plan.differences) != 0:
		logger.Printf("WARNING structure differs (%s). Rebuild will discard ALL existing rows.",
			strings.Join(plan.differences, ", "))
	case job.Mode == "overwrite":
		logger.Print("structure matches. TRUNCATE will discard ALL existing rows.")
	default:
		logger.Print("structure matches. Append will replace matching rows.")
	}

	file, err := os.CreateTemp(filepath.Join(dir, "work"), fmt.Sprintf("task-%d-*.tsv.zst.part", job.ID))
	if err != nil {
		return errors.New("cannot create private download artifact")
	}
	defer os.Remove(file.Name())
	defer file.Close()
	logger.Print("download started")
	a, err := source.download(job, file)
	if err != nil {
		logger.Printf("download stopped compressed_bytes=%d", a.bytes)
		return err
	}
	if len(a.Columns) != len(def.writable) {
		return errors.New("export column layout disagrees with source DDL")
	}
	for i, col := range a.Columns {
		if col != def.writable[i] {
			return errors.New("export column layout disagrees with source DDL")
		}
	}
	var predicateSQL string
	if a.Where != nil {
		predicateSQL, err = a.Where.sql(def.names, 0)
		if err != nil {
			return err
		}
	}
	if job.Mode == "append" && predicateSQL == "" {
		return errors.New("append requires a verified predicate")
	}
	logger.Printf("download verified rows=%d compressed_bytes=%d", *a.Rows, a.bytes)
	err = writeTarget(ctx, conn, job, plan, def, schema, tableSQL, predicateSQL, a, logger)
	if errors.Is(err, errRestoreSQLMode) {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	}
	return err
}
