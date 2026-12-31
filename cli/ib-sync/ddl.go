package main

import (
	"errors"
	"slices"
	"strings"

	"vitess.io/vitess/go/vt/sqlparser"
)

const parseAllVersions = "99.99.99"

func quote(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func parseDDL(ddl, version string) (sqlparser.Statement, error) {
	parser, err := sqlparser.New(sqlparser.Options{MySQLServerVersion: version})
	if err == nil {
		if statement, err := parser.ParseStrictDDL(ddl); err == nil {
			return statement, nil
		}
	}
	return nil, errors.New("cannot safely parse SHOW CREATE DDL")
}

func databaseDDL(ddl, version string) (*sqlparser.CreateDatabase, error) {
	statement, err := parseDDL(ddl, version)
	if err != nil {
		return nil, err
	}
	db, ok := statement.(*sqlparser.CreateDatabase)
	if !ok || !db.FullyParsed || !validName(db.DBName.String(), 64) {
		return nil, errors.New("source did not return a single CREATE DATABASE")
	}
	return db, nil
}

type tableDefinition struct {
	table    *sqlparser.CreateTable
	writable []exportColumn
	names    map[string]bool
	engine   string
}

func tableDDL(ddl, version, expected string, fold bool) (tableDefinition, error) {
	var def tableDefinition
	statement, err := parseDDL(ddl, version)
	if err != nil {
		return def, err
	}
	t, ok := statement.(*sqlparser.CreateTable)
	if !ok || !t.FullyParsed || t.Temp || t.Select != nil || t.OptLike != nil ||
		t.TableSpec == nil || !t.Table.Qualifier.IsEmpty() ||
		(t.Table.Name.String() != expected && !(fold && strings.EqualFold(t.Table.Name.String(), expected))) {
		return def, errors.New("expected a single base-table CREATE TABLE for the requested table")
	}
	def.table = t
	def.names = make(map[string]bool)
	for _, col := range t.TableSpec.Columns {
		name := col.Name.String()
		if !validName(name, 64) || def.names[name] {
			return def, errors.New("unsupported column name in table DDL")
		}
		def.names[name] = true
		if col.Type.Options != nil && col.Type.Options.As != nil {
			continue
		}
		switch strings.ToLower(col.Type.Type) {
		case "bit", "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob",
			"geometry", "point", "linestring", "polygon", "multipoint", "multilinestring",
			"multipolygon", "geometrycollection", "geomcollection":
			def.writable = append(def.writable, exportColumn{Name: name, Hex: true})
		default:
			def.writable = append(def.writable, exportColumn{Name: name})
		}
	}
	t.Table.Name = sqlparser.NewIdentifierCS(expected)
	t.IfNotExists = false
	for _, option := range t.TableSpec.Options {
		switch strings.ToUpper(option.Name) {
		case "ENGINE":
			def.engine = strings.ToLower(option.String)
			option.String = def.engine
		case "AUTO_INCREMENT", "CHARSET", "COLLATE", "COMMENT", "ROW_FORMAT", "KEY_BLOCK_SIZE",
			"COMPRESSION", "ENCRYPTION", "CHECKSUM", "DELAY_KEY_WRITE", "AVG_ROW_LENGTH",
			"MAX_ROWS", "MIN_ROWS", "PACK_KEYS", "STATS_AUTO_RECALC", "STATS_PERSISTENT",
			"STATS_SAMPLE_PAGES":
		default:
			return def, errors.New("unsupported table option in SHOW CREATE DDL")
		}
	}
	if !allowedEngine(def.engine) || len(def.writable) == 0 {
		return def, errors.New("unsupported MySQL table engine or layout")
	}
	if partition := t.TableSpec.PartitionOption; partition != nil {
		for _, part := range partition.Definitions {
			opts := part.Options
			if opts == nil {
				continue
			}
			if unsafePartition(opts.DataDirectory, opts.IndexDirectory, opts.TableSpace, opts.Engine) {
				return def, errors.New("unsupported partition storage option")
			}
			for _, sub := range opts.SubPartitionDefinitions {
				if opts := sub.Options; opts != nil &&
					unsafePartition(opts.DataDirectory, opts.IndexDirectory, opts.TableSpace, opts.Engine) {
					return def, errors.New("unsupported subpartition storage option")
				}
			}
		}
	}
	return def, nil
}

func allowedEngine(engine string) bool {
	return engine == "innodb" || engine == "myisam" || engine == "memory"
}

func unsafePartition(data, index *sqlparser.Literal, space string, engine *sqlparser.PartitionEngine) bool {
	return data != nil || index != nil || space != "" ||
		(engine != nil && !allowedEngine(strings.ToLower(engine.Name)))
}

func normalizedOptions(options sqlparser.TableOptions) sqlparser.TableOptions {
	result := make(sqlparser.TableOptions, 0, len(options))
	for _, opt := range options {
		if !strings.EqualFold(opt.Name, "AUTO_INCREMENT") {
			result = append(result, opt)
		}
	}
	slices.SortStableFunc(result, func(a, b *sqlparser.TableOption) int {
		return strings.Compare(a.Name, b.Name)
	})
	return result
}

func differences(source, target tableDefinition) []string {
	a, b := source.table.TableSpec, target.table.TableSpec
	groups := []struct {
		label string
		a, b  *sqlparser.TableSpec
	}{
		{"column definitions/order", &sqlparser.TableSpec{Columns: a.Columns}, &sqlparser.TableSpec{Columns: b.Columns}},
		{"indexes", &sqlparser.TableSpec{Indexes: a.Indexes}, &sqlparser.TableSpec{Indexes: b.Indexes}},
		{"constraints", &sqlparser.TableSpec{Constraints: a.Constraints}, &sqlparser.TableSpec{Constraints: b.Constraints}},
		{"engine, character set, collation or table options",
			&sqlparser.TableSpec{Options: normalizedOptions(a.Options)},
			&sqlparser.TableSpec{Options: normalizedOptions(b.Options)}},
		{"partition definitions", &sqlparser.TableSpec{PartitionOption: a.PartitionOption},
			&sqlparser.TableSpec{PartitionOption: b.PartitionOption}},
	}
	var changes []string
	for _, group := range groups {
		if sqlparser.CanonicalString(group.a) != sqlparser.CanonicalString(group.b) {
			changes = append(changes, group.label)
		}
	}
	return changes
}
