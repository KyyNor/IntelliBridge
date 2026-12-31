package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/klauspost/compress/zstd"
)

const rowLimit = 5_000_000

type sourceClient struct {
	base, token string
	http        *http.Client
}

func newSource(cfg settings) sourceClient {
	return sourceClient{
		base: strings.TrimRight(cfg.IBURL, "/"), token: cfg.IBToken,
		http: &http.Client{
			Timeout: 2 * time.Hour,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

func (c sourceClient) postContext(ctx context.Context, endpoint string, payload any) (*http.Response, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, errors.New("encode source request")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/api/mysql/export/"+endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, errors.New("invalid source URL")
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, errors.New("source HTTP request failed or timed out")
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("source denied %s request (HTTP %d)", endpoint, resp.StatusCode)
	}
	return resp, nil
}

func readJSON(r io.Reader, result any) error {
	const maxJSON = 4 << 20
	payload, err := io.ReadAll(io.LimitReader(r, maxJSON+1))
	if err != nil || len(payload) > maxJSON || json.Unmarshal(payload, result) != nil {
		return errors.New("invalid or incomplete source JSON")
	}
	return nil
}

func (c sourceClient) schema(databaseID, kind, table string) (string, error) {
	payload := map[string]string{"database_id": databaseID, "type": kind}
	if table != "" {
		payload["table"] = table
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	resp, err := c.postContext(ctx, "schema", payload)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var result struct{ DDL string }
	if err := readJSON(resp.Body, &result); err != nil {
		return "", err
	}
	return result.DDL, nil
}

type exportColumn struct {
	Name string
	Hex  bool
}

type predicate struct {
	Op    string
	Value string
	Args  []predicate
}

var numeric = regexp.MustCompile(`^-?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$`)

func (p predicate) sql(columns map[string]bool, depth int) (string, error) {
	bad := errors.New("invalid source predicate")
	if depth > 32 {
		return "", bad
	}
	args := make([]string, 0, len(p.Args))
	for _, arg := range p.Args {
		part, err := arg.sql(columns, depth+1)
		if err != nil {
			return "", err
		}
		args = append(args, part)
	}
	switch p.Op {
	case "column":
		if len(args) == 0 && columns[p.Value] {
			return quote(p.Value), nil
		}
	case "text":
		if len(args) == 0 && utf8.ValidString(p.Value) {
			return "CONVERT(X'" + hex.EncodeToString([]byte(p.Value)) + "' USING utf8mb4)", nil
		}
	case "number":
		if len(args) == 0 && numeric.MatchString(p.Value) {
			return p.Value, nil
		}
	case "NULL", "TRUE", "FALSE":
		if len(args) == 0 && p.Value == "" {
			return p.Op, nil
		}
	case "NOT":
		if len(args) == 1 && p.Value == "" {
			return "(NOT " + args[0] + ")", nil
		}
	case "IN":
		if len(args) >= 2 && p.Value == "" {
			return "(" + args[0] + " IN (" + strings.Join(args[1:], ", ") + "))", nil
		}
	case "BETWEEN":
		if len(args) == 3 && p.Value == "" {
			return "(" + args[0] + " BETWEEN " + args[1] + " AND " + args[2] + ")", nil
		}
	case "IS":
		if len(args) == 2 && p.Value == "" && (args[1] == "NULL" || args[1] == "TRUE" || args[1] == "FALSE") {
			return "(" + args[0] + " IS " + args[1] + ")", nil
		}
	case "=", "<>", ">", ">=", "<", "<=", "<=>", "LIKE", "AND", "OR":
		if len(args) == 2 && p.Value == "" {
			return "(" + args[0] + " " + p.Op + " " + args[1] + ")", nil
		}
	}
	return "", bad
}

type manifest struct {
	OK      bool
	Rows    *int64
	SHA256  string
	Code    string
	Columns []exportColumn
	Where   *predicate
}

type artifact struct {
	file *os.File
	manifest
	bytes int64
}

type endTracker struct {
	io.Reader
	last []byte
}

func (r *endTracker) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if n >= cap(r.last) {
		r.last = append(r.last[:0], p[n-cap(r.last):n]...)
	} else if n > 0 {
		keep := min(len(r.last), cap(r.last)-n)
		copy(r.last, r.last[len(r.last)-keep:])
		r.last = append(r.last[:keep], p[:n]...)
	}
	return n, err
}

func (c sourceClient) download(job task, file *os.File) (artifact, error) {
	result := artifact{file: file}
	payload := map[string]string{"database_id": job.DatabaseID, "table": job.Table}
	if job.Where != "" {
		payload["where"] = job.Where
	}
	resp, err := c.postContext(context.Background(), "data", payload)
	if err != nil {
		return result, err
	}
	defer resp.Body.Close()
	media, params, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	boundary := params["boundary"]
	if err != nil || media != "multipart/mixed" || len(boundary) == 0 || len(boundary) > 70 {
		return result, errors.New("invalid export content type")
	}
	end := []byte("\r\n--" + boundary + "--\r\n")
	tracked := &endTracker{Reader: resp.Body, last: make([]byte, 0, len(end))}
	parts := multipart.NewReader(tracked, boundary)
	part, err := parts.NextRawPart()
	if err != nil || part.Header.Get("Content-Type") != "application/zstd" {
		return result, errors.New("missing Zstd export part")
	}
	digest := sha256.New()
	result.bytes, err = io.Copy(io.MultiWriter(file, digest), part)
	if err != nil {
		return result, errors.New("compressed download interrupted or local write failed")
	}
	tail, err := parts.NextRawPart()
	if err != nil || tail.Header.Get("Content-Type") != "application/json" {
		return result, errors.New("missing export result")
	}
	if err := readJSON(tail, &result.manifest); err != nil {
		return result, err
	}
	if _, err := parts.NextRawPart(); err != io.EOF {
		return result, errors.New("missing or invalid closing multipart boundary")
	}
	// Read through transport EOF as well. The MIME parser accepts a last line
	// without CRLF, while the export protocol requires the complete closing line.
	if extra, err := io.Copy(io.Discard, io.LimitReader(tracked, 1024)); err != nil || extra != 0 ||
		!bytes.Equal(tracked.last, end) {
		return result, errors.New("incomplete export response")
	}
	if !result.OK {
		if result.Code == "ROW_LIMIT_EXCEEDED" {
			return result, errors.New("source row limit exceeded (5000000)")
		}
		return result, errors.New("source export failed")
	}
	if result.Rows == nil || *result.Rows < 0 || *result.Rows > rowLimit ||
		len(result.Columns) == 0 || (result.Where == nil) != (job.Where == "") {
		return result, errors.New("invalid successful export manifest")
	}
	if result.SHA256 != hex.EncodeToString(digest.Sum(nil)) {
		return result, errors.New("compressed SHA-256 mismatch")
	}
	if err := file.Sync(); err != nil {
		return result, errors.New("cannot flush compressed artifact to disk")
	}
	if err := result.verifyTSV(); err != nil {
		return result, err
	}
	return result, nil
}

func (a artifact) decoder() (*zstd.Decoder, error) {
	if _, err := a.file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	return zstd.NewReader(a.file, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(64<<20))
}

func (a artifact) verifyTSV() error {
	var headerBytes [zstd.HeaderMaxSize]byte
	n, err := a.file.ReadAt(headerBytes[:], 0)
	var header zstd.Header
	if (err != nil && err != io.EOF) || header.Decode(headerBytes[:n]) != nil || header.Skippable {
		return errors.New("missing Zstd frame")
	}
	decoder, err := a.decoder()
	if err != nil {
		return errors.New("cannot open Zstd stream")
	}
	defer decoder.Close()
	var rows int64
	fields, partial := 1, false
	buf := make([]byte, 128<<10)
	for {
		n, err := decoder.Read(buf)
		for _, b := range buf[:n] {
			switch b {
			case '\n':
				rows++
				if fields != len(a.Columns) || rows > *a.Rows {
					return errors.New("TSV field or row count mismatch")
				}
				fields, partial = 1, false
			case '\t':
				fields++
				partial = true
			default:
				partial = true
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return errors.New("corrupt or incomplete Zstd stream")
		}
	}
	if partial || rows != *a.Rows {
		return errors.New("TSV row count mismatch")
	}
	return nil
}
