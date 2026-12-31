package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func TestDownloadChecksIntegrityBeforeReturningArtifact(t *testing.T) {
	encoder, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	compressed := encoder.EncodeAll([]byte("1\t\\N\n2\t\\\\N\n3\t中文\\n换行\n"), nil)
	for _, test := range []struct {
		name string
		data []byte
		rows int64
		cut  int
		want string
	}{
		{"compatible", compressed, 3, 0, ""},
		{"closing boundary truncated", compressed, 3, 2, "incomplete export response"},
		{"verified digest of corrupt Zstd", compressed[:len(compressed)-1], 3, 0, "incomplete Zstd"},
		{"incorrect rows", compressed, 4, 0, "row count mismatch"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var body bytes.Buffer
			writer := multipart.NewWriter(&body)
			metadata := func(media string) textproto.MIMEHeader {
				return textproto.MIMEHeader{"Content-Type": []string{media}}
			}
			part, err := writer.CreatePart(metadata("application/zstd"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := part.Write(test.data); err != nil {
				t.Fatal(err)
			}
			tail, err := writer.CreatePart(metadata("application/json"))
			if err != nil {
				t.Fatal(err)
			}
			out := manifest{
				OK: true, Rows: &test.rows, SHA256: fmt.Sprintf("%x", sha256.Sum256(test.data)),
				Columns: []exportColumn{{Name: "id"}, {Name: "msg"}},
			}
			if err := json.NewEncoder(tail).Encode(out); err != nil {
				t.Fatal(err)
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "multipart/mixed; boundary="+writer.Boundary())
				_, _ = w.Write(body.Bytes()[:body.Len()-test.cut])
			}))
			defer server.Close()
			artifactFile, err := os.Create(filepath.Join(t.TempDir(), "fixture.part"))
			if err != nil {
				t.Fatal(err)
			}
			defer artifactFile.Close()
			source := newSource(settings{IBURL: server.URL, IBToken: "test-token"})
			a, err := source.download(task{DatabaseID: "test_db", Table: "rows"}, artifactFile)
			if test.want == "" && (err != nil || *a.Rows != test.rows) {
				t.Fatalf("manifest %+v, error %v", a.manifest, err)
			}
			if test.want != "" && (err == nil || !strings.Contains(err.Error(), test.want)) {
				t.Fatalf("wanted error containing %q, got %v", test.want, err)
			}
		})
	}
}

func TestStrictDDLComparison(t *testing.T) {
	source := "CREATE TABLE t (id int NOT NULL AUTO_INCREMENT PRIMARY KEY, msg varchar(12) " +
		"/*!80023 INVISIBLE */, derived int GENERATED ALWAYS AS (id+1) STORED)" +
		" ENGINE=InnoDB AUTO_INCREMENT=50 DEFAULT CHARSET=utf8mb4"
	destination := strings.ReplaceAll(strings.ReplaceAll(source, "50", "900"), "/*!80023 INVISIBLE */", "INVISIBLE")
	a, err := tableDDL(source, parseAllVersions, "t", false)
	if err != nil {
		t.Fatal(err)
	}
	b, err := tableDDL(destination, "8.4.13", "t", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(a.writable) != 2 || len(differences(a, b)) != 0 {
		t.Fatal("generated, invisible or AUTO_INCREMENT handling disagrees")
	}
	for _, change := range []string{
		strings.Replace(source, "varchar(12)", "varchar(16)", 1),
		strings.Replace(source, "id+1", "id+2", 1),
		strings.Replace(source, "utf8mb4", "latin1", 1),
	} {
		modified, err := tableDDL(change, parseAllVersions, "t", false)
		if err != nil || len(differences(a, modified)) == 0 {
			t.Fatalf("expected structure difference, got %v", err)
		}
	}
	for _, unsafe := range []string{
		source + "; SELECT 2", source + " AS SELECT 2",
		"CREATE TABLE t (id int) ENGINE=FEDERATED CONNECTION='example'",
		"CREATE TABLE elsewhere.t (id int) ENGINE=InnoDB",
		"CREATE TABLE wrong_name (id int) ENGINE=InnoDB",
	} {
		if _, err := tableDDL(unsafe, parseAllVersions, "t", false); err == nil {
			t.Fatalf("accepted an incompatible DDL %q", unsafe)
		}
	}
}

func TestVerifiedPredicateRendering(t *testing.T) {
	col := predicate{Op: "column", Value: "table_column"}
	text := predicate{Op: "text", Value: "a'b\\c"}
	expr := predicate{Op: "=", Args: []predicate{col, text}}
	allowed := map[string]bool{"table_column": true}
	want := "(" + quote(col.Value) + " = CONVERT(X'6127625c63' USING utf8mb4))"
	if actual, err := expr.sql(allowed, 0); err != nil || actual != want {
		t.Fatalf("rendered %s (%v)", actual, err)
	}
	expr.Args[1] = predicate{Op: "number", Value: "0 OR 1"}
	if _, err := expr.sql(allowed, 0); err == nil {
		t.Fatal("accepted a malformed literal")
	}
	if _, err := col.sql(map[string]bool{"other_column": true}, 0); err == nil {
		t.Fatal("accepted a column outside the validated layout")
	}
}
