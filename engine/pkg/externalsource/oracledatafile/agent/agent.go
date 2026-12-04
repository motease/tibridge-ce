// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

// Package agent serves the datafiles of an Oracle database host read-only
// over HTTP, for a datafile snapshot that reads the live files instead of
// RMAN copies. The agent needs no database account: only an OS user that may
// read the datafiles (for example a member of their group, oinstall, which
// gives no SYSDBA). It re-reads a block that DBWR is writing until it is
// whole, as RMAN does.
package agent

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/ticdc/pkg/externalsource/oracledatafile"
	"golang.org/x/time/rate"
)

// MaxRead bounds the bytes of one read.
const MaxRead = 64 << 20

// Server serves files under its allowed directories.
type Server struct {
	// Allow are the directories whose files may be read (with their
	// subdirectories), after resolving symbolic links.
	Allow []string
	// Token authenticates the client (Authorization: Bearer).
	Token string
	// Limit bounds the bytes read from disk per second; nil is no limit.
	Limit *rate.Limiter
	// Gzip compresses responses for clients that accept it.
	Gzip bool
	// Retries bounds the reads of a block that is not whole.
	Retries int
	// Log logs a request; nil logs nothing.
	Log func(format string, args ...any)
	// WorkDir holds the packs (POST /v1/pack); empty serves no packs.
	WorkDir string

	mu   sync.Mutex
	jobs map[string]*PackJob
}

// PackRequest asks for the packs of datafiles: their header blocks and
// extents (oracledatafile.WritePack).
type PackRequest struct {
	ID    string     `json:"id"`
	Files []PackFile `json:"files"`
}

// PackFile is a datafile and the extents to pack.
type PackFile struct {
	Path    string                  `json:"path"`
	Extents []oracledatafile.Extent `json:"extents"`
}

// PackJob is the state of a pack request.
type PackJob struct {
	State  string       `json:"state"` // running, done, failed
	Error  string       `json:"error,omitempty"`
	Packs  []PackResult `json:"packs"`
	Bytes  int64        `json:"bytes"` // written so far
	Start  time.Time    `json:"start"`
	Finish time.Time    `json:"finish,omitempty"`
}

// PackResult is a pack written.
type PackResult struct {
	Path    string `json:"path"` // the datafile
	Pack    string `json:"pack"` // the pack, readable with /v1/read
	Bytes   int64  `json:"bytes"`
	Rereads int    `json:"rereads"`
}

var packID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func (s *Server) logf(format string, args ...any) {
	if s.Log != nil {
		s.Log(format, args...)
	}
}

// Handler is the HTTP handler: /v1/ping, /v1/size?path=, /v1/read?path=&off=&len=&bs=.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/ping", s.auth(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{"agent": "oracle-datafile-agent", "allow": s.Allow})
	}))
	mux.HandleFunc("/v1/size", s.auth(func(w http.ResponseWriter, r *http.Request) {
		f, path, err := s.open(r.URL.Query().Get("path"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusForbidden)
			return
		}
		defer f.Close()
		st, err := f.Stat()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, map[string]any{"path": path, "size": st.Size()})
	}))
	mux.HandleFunc("/v1/read", s.auth(s.read))
	mux.HandleFunc("/v1/pack", s.auth(s.pack))
	mux.HandleFunc("/v1/remove", s.auth(s.remove))
	return mux
}

// pack starts (POST) or reports (GET ?id=) a pack request.
func (s *Server) pack(w http.ResponseWriter, r *http.Request) {
	if s.WorkDir == "" {
		http.Error(w, "the agent has no --work-dir for packs", http.StatusNotImplemented)
		return
	}
	if r.Method == http.MethodGet {
		s.mu.Lock()
		job := s.jobs[r.URL.Query().Get("id")]
		var out PackJob
		if job != nil {
			out = *job
		}
		s.mu.Unlock()
		if job == nil {
			http.Error(w, "no such pack request", http.StatusNotFound)
			return
		}
		writeJSON(w, out)
		return
	}
	var req PackRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 16<<20)).Decode(&req); err != nil || !packID.MatchString(req.ID) || len(req.Files) == 0 {
		http.Error(w, fmt.Sprintf("bad pack request: %v", err), http.StatusBadRequest)
		return
	}
	var files []*os.File
	for _, pf := range req.Files {
		f, _, err := s.open(pf.Path)
		if err != nil {
			for _, f := range files {
				f.Close()
			}
			http.Error(w, err.Error(), http.StatusForbidden)
			return
		}
		files = append(files, f)
	}
	dir := filepath.Join(s.WorkDir, req.ID)
	s.mu.Lock()
	if s.jobs == nil {
		s.jobs = map[string]*PackJob{}
	}
	if job := s.jobs[req.ID]; job != nil && job.State == "running" {
		s.mu.Unlock()
		for _, f := range files {
			f.Close()
		}
		http.Error(w, "the pack request is running", http.StatusConflict)
		return
	}
	job := &PackJob{State: "running", Start: time.Now()}
	s.jobs[req.ID] = job
	s.mu.Unlock()
	go s.runPack(req, files, dir, job)
	w.WriteHeader(http.StatusAccepted)
	writeJSON(w, map[string]string{"id": req.ID, "state": "running"})
}

func (s *Server) runPack(req PackRequest, files []*os.File, dir string, job *PackJob) {
	defer func() {
		for _, f := range files {
			f.Close()
		}
	}()
	fail := func(err error) {
		s.mu.Lock()
		job.State, job.Error, job.Finish = "failed", err.Error(), time.Now()
		s.mu.Unlock()
		s.logf("pack %s failed: %v", req.ID, err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		fail(err)
		return
	}
	for i, pf := range req.Files {
		st, err := files[i].Stat()
		if err != nil {
			fail(err)
			return
		}
		out := filepath.Join(dir, fmt.Sprintf("%03d-%s.odfpack", i, filepath.Base(pf.Path)))
		w, err := os.OpenFile(out+".part", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
		if err != nil {
			fail(err)
			return
		}
		cw := &countWriter{w: w, add: func(n int) { s.mu.Lock(); job.Bytes += int64(n); s.mu.Unlock() }}
		ph, err := oracledatafile.WritePack(cw, pf.Path, &limitedReader{f: files[i], s: s}, st.Size(), pf.Extents, s.Retries)
		if err == nil {
			err = w.Sync()
		}
		if cerr := w.Close(); err == nil {
			err = cerr
		}
		if err == nil {
			err = os.Rename(out+".part", out)
		}
		if err != nil {
			fail(fmt.Errorf("%s: %w", pf.Path, err))
			return
		}
		s.mu.Lock()
		job.Packs = append(job.Packs, PackResult{Path: pf.Path, Pack: out, Bytes: cw.n, Rereads: ph.Rereads})
		s.mu.Unlock()
		s.logf("pack %s: %s -> %s, %d bytes, %d blocks read again", req.ID, pf.Path, out, cw.n, ph.Rereads)
	}
	s.mu.Lock()
	job.State, job.Finish = "done", time.Now()
	s.mu.Unlock()
}

// remove deletes the packs of a request (POST, JSON {"id": ...}).
func (s *Server) remove(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID string `json:"id"`
	}
	if s.WorkDir == "" || json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req) != nil || !packID.MatchString(req.ID) {
		http.Error(w, "bad remove request", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	job := s.jobs[req.ID]
	if job != nil && job.State == "running" {
		s.mu.Unlock()
		http.Error(w, "the pack request is running", http.StatusConflict)
		return
	}
	delete(s.jobs, req.ID)
	s.mu.Unlock()
	if err := os.RemoveAll(filepath.Join(s.WorkDir, req.ID)); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string]string{"id": req.ID, "state": "removed"})
}

type countWriter struct {
	w   io.Writer
	n   int64
	add func(int)
}

func (c *countWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	c.add(n)
	return n, err
}

// limitedReader reads through the server's rate limit.
type limitedReader struct {
	f *os.File
	s *Server
}

func (l *limitedReader) ReadAt(p []byte, off int64) (int, error) {
	if err := l.s.wait(context.Background(), len(p)); err != nil {
		return 0, err
	}
	return l.f.ReadAt(p, off)
}

// Pack packs datafiles into dir without a server: the agent's command line
// for a DBA who copies the packs over.
func Pack(req PackRequest, dir string, retries int, limit *rate.Limiter, logf func(string, ...any)) (*PackJob, error) {
	s := &Server{Allow: []string{"/"}, Retries: retries, Limit: limit, Log: logf, WorkDir: dir}
	var files []*os.File
	for _, pf := range req.Files {
		f, err := os.Open(pf.Path)
		if err != nil {
			for _, f := range files {
				f.Close()
			}
			return nil, err
		}
		files = append(files, f)
	}
	job := &PackJob{State: "running", Start: time.Now()}
	s.runPack(req, files, dir, job)
	if job.State != "done" {
		return job, errors.New(job.Error)
	}
	return job, nil
}

func (s *Server) auth(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if s.Token == "" || subtle.ConstantTimeCompare([]byte(got), []byte(s.Token)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			http.Error(w, "GET or POST only", http.StatusMethodNotAllowed)
			return
		}
		h(w, r)
	}
}

// open opens a file under an allowed directory, for reading.
func (s *Server) open(path string) (*os.File, string, error) {
	if !filepath.IsAbs(path) {
		return nil, "", fmt.Errorf("%q is not an absolute path", path)
	}
	real, err := filepath.EvalSymlinks(filepath.Clean(path))
	if err != nil {
		return nil, "", err
	}
	allowed := false
	dirs := s.Allow
	if s.WorkDir != "" {
		dirs = append(append([]string(nil), dirs...), s.WorkDir)
	}
	for _, dir := range dirs {
		d, err := filepath.EvalSymlinks(filepath.Clean(dir))
		if err != nil {
			continue
		}
		if strings.HasPrefix(real, d+string(filepath.Separator)) {
			allowed = true
			break
		}
	}
	if !allowed {
		return nil, "", fmt.Errorf("%s is not under an allowed directory", path)
	}
	f, err := os.Open(real)
	if err != nil {
		return nil, "", err
	}
	if st, err := f.Stat(); err != nil || !st.Mode().IsRegular() {
		f.Close()
		return nil, "", fmt.Errorf("%s is not a regular file", path)
	}
	return f, real, nil
}

// read returns len bytes at off; with bs, every block of bs bytes in them is
// whole: one that is not is read again, Retries times at most.
func (s *Server) read(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	off, err1 := strconv.ParseInt(q.Get("off"), 10, 64)
	n, err2 := strconv.Atoi(q.Get("len"))
	bs, _ := strconv.Atoi(q.Get("bs"))
	if err1 != nil || err2 != nil || off < 0 || n <= 0 || n > MaxRead || bs < 0 || bs > 0 && (off%int64(bs) != 0 || n%bs != 0) {
		http.Error(w, "bad off, len or bs", http.StatusBadRequest)
		return
	}
	f, _, err := s.open(q.Get("path"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}
	defer f.Close()
	buf := make([]byte, n)
	if err := s.wait(r.Context(), n); err != nil {
		return
	}
	got, err := f.ReadAt(buf, off)
	if err != nil && !errors.Is(err, io.EOF) {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	buf = buf[:got]
	if bs > 0 {
		for b := 0; b+bs <= len(buf); b += bs {
			block := buf[b : b+bs]
			for try := 0; oracledatafile.VerifyBlock(block) != nil; try++ {
				if try == s.Retries {
					http.Error(w, fmt.Sprintf("block %d is not whole after %d reads: %v", (off+int64(b))/int64(bs),
						try+1, oracledatafile.VerifyBlock(block)), http.StatusConflict)
					return
				}
				time.Sleep(time.Duration(try+1) * 5 * time.Millisecond)
				if err := s.wait(r.Context(), bs); err != nil {
					return
				}
				if _, err := f.ReadAt(block, off+int64(b)); err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				s.logf("re-read block %d of %s", (off+int64(b))/int64(bs), f.Name())
			}
		}
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	var out io.Writer = w
	if s.Gzip && strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
		w.Header().Set("Content-Encoding", "gzip")
		gz, _ := gzip.NewWriterLevel(w, gzip.BestSpeed)
		defer gz.Close()
		out = gz
	} else {
		w.Header().Set("Content-Length", strconv.Itoa(len(buf)))
	}
	_, _ = out.Write(buf)
}

func (s *Server) wait(ctx context.Context, n int) error {
	if s.Limit == nil {
		return nil
	}
	for n > 0 {
		k := min(n, s.Limit.Burst())
		if err := s.Limit.WaitN(ctx, k); err != nil {
			return err
		}
		n -= k
	}
	return nil
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// Client reads files through an agent.
type Client struct {
	URL   string // http://host:port
	Token string
	HTTP  *http.Client
}

// Source opens a file of the agent as a datafile source; reads are of whole
// blocks once the block size is known (SetBlockSize).
func (c *Client) Source(ctx context.Context, path string) (*Source, error) {
	var v struct {
		Size int64 `json:"size"`
	}
	if err := c.getJSON(ctx, "/v1/size?path="+urlEscape(path), &v); err != nil {
		return nil, err
	}
	return &Source{c: c, ctx: ctx, path: path, size: v.Size}, nil
}

// Ping checks the agent and the token.
func (c *Client) Ping(ctx context.Context) error {
	var v map[string]any
	return c.getJSON(ctx, "/v1/ping", &v)
}

func (c *Client) get(ctx context.Context, path string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(c.URL, "/")+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		return nil, &StatusError{Code: resp.StatusCode, Msg: strings.TrimSpace(string(msg))}
	}
	return resp, nil
}

func (c *Client) getJSON(ctx context.Context, path string, v any) error {
	resp, err := c.get(ctx, path)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return json.NewDecoder(resp.Body).Decode(v)
}

// StartPack asks the agent for packs (POST /v1/pack).
func (c *Client) StartPack(ctx context.Context, req PackRequest) error {
	return c.post(ctx, "/v1/pack", req, nil)
}

// PackStatus reports a pack request.
func (c *Client) PackStatus(ctx context.Context, id string) (*PackJob, error) {
	var job PackJob
	if err := c.getJSON(ctx, "/v1/pack?id="+urlEscape(id), &job); err != nil {
		return nil, err
	}
	return &job, nil
}

// RemovePacks deletes the packs of a request on the agent's host.
func (c *Client) RemovePacks(ctx context.Context, id string) error {
	return c.post(ctx, "/v1/remove", map[string]string{"id": id}, nil)
}

// Download copies a file of the agent (a pack) to path, in parts of MaxRead.
func (c *Client) Download(ctx context.Context, remote, path string) (int64, error) {
	src, err := c.Source(ctx, remote)
	if err != nil {
		return 0, err
	}
	f, err := os.Create(path + ".part")
	if err != nil {
		return 0, err
	}
	buf := make([]byte, MaxRead)
	var off int64
	for off < src.size {
		n := int(min(int64(len(buf)), src.size-off))
		got, err := src.ReadAt(buf[:n], off)
		if err == nil || errors.Is(err, io.EOF) && got == n {
			_, err = f.WriteAt(buf[:got], off)
		}
		if err != nil {
			f.Close()
			return off, err
		}
		off += int64(got)
	}
	if err := f.Close(); err != nil {
		return off, err
	}
	return off, os.Rename(path+".part", path)
}

func (c *Client) post(ctx context.Context, path string, body, out any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.URL, "/")+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return &StatusError{Code: resp.StatusCode, Msg: strings.TrimSpace(string(msg))}
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

// StatusError is an error status of the agent.
type StatusError struct {
	Code int
	Msg  string
}

func (e *StatusError) Error() string { return fmt.Sprintf("datafile agent: %d %s", e.Code, e.Msg) }

// Source is a file read through an agent.
type Source struct {
	c         *Client
	ctx       context.Context
	path      string
	size      int64
	blockSize int
}

// SetBlockSize makes every later read check the blocks it returns.
func (s *Source) SetBlockSize(bs int) { s.blockSize = bs }

// Size is the size of the file when it was opened.
func (s *Source) Size() int64 { return s.size }

// Close does nothing: reads are requests.
func (s *Source) Close() error { return nil }

// ReadAt reads len(p) bytes at off, in parts of MaxRead, retrying network
// errors.
func (s *Source) ReadAt(p []byte, off int64) (int, error) {
	done := 0
	for done < len(p) {
		n := min(len(p)-done, MaxRead)
		if s.blockSize > 0 {
			n -= n % s.blockSize
		}
		got, err := s.readPart(p[done:done+n], off+int64(done))
		done += got
		if err != nil {
			return done, err
		}
		if got < n {
			return done, io.EOF
		}
	}
	return done, nil
}

func (s *Source) readPart(p []byte, off int64) (int, error) {
	q := fmt.Sprintf("/v1/read?path=%s&off=%d&len=%d", urlEscape(s.path), off, len(p))
	if s.blockSize > 0 && off%int64(s.blockSize) == 0 && len(p)%s.blockSize == 0 {
		q += "&bs=" + strconv.Itoa(s.blockSize)
	}
	var lastErr error
	for try := 0; try < 4; try++ {
		if try > 0 {
			select {
			case <-s.ctx.Done():
				return 0, s.ctx.Err()
			case <-time.After(time.Duration(try) * time.Second):
			}
		}
		resp, err := s.c.get(s.ctx, q)
		if err != nil {
			var se *StatusError
			if errors.As(err, &se) && se.Code != http.StatusConflict && se.Code < 500 {
				return 0, err
			}
			lastErr = err
			continue
		}
		n, err := io.ReadFull(resp.Body, p)
		resp.Body.Close()
		if err == nil || errors.Is(err, io.ErrUnexpectedEOF) && off+int64(n) >= s.size {
			return n, nil
		}
		lastErr = err
	}
	return 0, fmt.Errorf("read %s at %d: %w", s.path, off, lastErr)
}

func urlEscape(s string) string {
	r := strings.NewReplacer("%", "%25", "&", "%26", "+", "%2B", " ", "%20", "#", "%23", "?", "%3F")
	return r.Replace(s)
}
