package sync

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gfs-client/chunking"
	"gfs-client/control"
	"gfs-client/session"
)

// Config controls a multi-device sync loop.
type Config struct {
	LocalRoot    string
	RemotePrefix string
	Gateway      string
	DeviceID     string
	PollEvery    time.Duration
	LocalEvery   time.Duration
	StateDir     string
	Include      []string // optional relative path prefixes; empty = all
	UseWatch     bool
	ChunkCfg     chunking.Config
}

// Agent keeps LocalRoot mirrored with RemotePrefix.
type Agent struct {
	cfg     Config
	sess    *session.Session
	ctrl    *control.Client
	index   *Index
	queue   *Queue
	status  string
	cancel  context.CancelFunc
}

func NewAgent(cfg Config, sess *session.Session) (*Agent, error) {
	if cfg.LocalRoot == "" || cfg.RemotePrefix == "" {
		return nil, fmt.Errorf("local root and remote prefix required")
	}
	if cfg.DeviceID == "" {
		host, _ := os.Hostname()
		cfg.DeviceID = "dev-" + host
	}
	if cfg.PollEvery <= 0 {
		cfg.PollEvery = 5 * time.Second
	}
	if cfg.LocalEvery <= 0 {
		cfg.LocalEvery = 3 * time.Second
	}
	if cfg.StateDir == "" {
		cfg.StateDir = filepath.Join(cfg.LocalRoot, ".shardfs-sync")
	}
	if err := os.MkdirAll(cfg.LocalRoot, 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.StateDir, 0o700); err != nil {
		return nil, err
	}
	idx, err := LoadIndex(filepath.Join(cfg.StateDir, "index.json"), cfg.DeviceID)
	if err != nil {
		return nil, err
	}
	q, err := LoadQueue(filepath.Join(cfg.StateDir, "offline.json"))
	if err != nil {
		return nil, err
	}
	token, err := control.LoadToken()
	if err != nil {
		return nil, err
	}
	return &Agent{
		cfg:    cfg,
		sess:   sess,
		ctrl:   control.New(cfg.Gateway, token),
		index:  idx,
		queue:  q,
		status: "idle",
	}, nil
}

func (a *Agent) Status() string { return a.status }

func (a *Agent) Stop() {
	if a.cancel != nil {
		a.cancel()
	}
}

// Run blocks until ctx is cancelled.
func (a *Agent) Run(ctx context.Context) error {
	ctx, a.cancel = context.WithCancel(ctx)
	defer a.cancel()

	_ = a.sess.Mkdir(a.cfg.RemotePrefix)

	if a.cfg.UseWatch {
		go a.watchSSE(ctx)
	}

	localTicker := time.NewTicker(a.cfg.LocalEvery)
	remoteTicker := time.NewTicker(a.cfg.PollEvery)
	defer localTicker.Stop()
	defer remoteTicker.Stop()

	a.tickLocal()
	a.tickRemote()
	a.flushQueue()

	for {
		select {
		case <-ctx.Done():
			a.status = "stopped"
			_ = a.index.Save()
			_ = a.queue.Save()
			return nil
		case <-localTicker.C:
			a.tickLocal()
			a.flushQueue()
		case <-remoteTicker.C:
			a.tickRemote()
		}
	}
}

func (a *Agent) included(rel string) bool {
	if len(a.cfg.Include) == 0 {
		return true
	}
	rel = filepath.ToSlash(rel)
	for _, p := range a.cfg.Include {
		p = strings.Trim(filepath.ToSlash(p), "/")
		if rel == p || strings.HasPrefix(rel, p+"/") {
			return true
		}
	}
	return false
}

func (a *Agent) remoteFor(rel string) string {
	rel = filepath.ToSlash(rel)
	prefix := strings.TrimRight(a.cfg.RemotePrefix, "/")
	return prefix + "/" + strings.TrimLeft(rel, "/")
}

func (a *Agent) localFor(remote string) string {
	prefix := strings.TrimRight(a.cfg.RemotePrefix, "/")
	rel := strings.TrimPrefix(remote, prefix)
	rel = strings.TrimPrefix(rel, "/")
	return filepath.Join(a.cfg.LocalRoot, filepath.FromSlash(rel))
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func hashesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (a *Agent) tickLocal() {
	a.status = "scanning_local"
	_ = filepath.Walk(a.cfg.LocalRoot, func(path string, info os.FileInfo, err error) error {
		if err != nil || info == nil {
			return nil
		}
		if info.IsDir() {
			base := info.Name()
			if base == ".shardfs-sync" || strings.HasPrefix(base, ".") {
				if path == a.cfg.StateDir || base == ".shardfs-sync" {
					return filepath.SkipDir
				}
			}
			return nil
		}
		if strings.Contains(info.Name(), "(conflict-") {
			return nil
		}
		rel, err := filepath.Rel(a.cfg.LocalRoot, path)
		if err != nil {
			return nil
		}
		rel = filepath.ToSlash(rel)
		if !a.included(rel) {
			return nil
		}
		remote := a.remoteFor(rel)
		sum, err := fileSHA256(path)
		if err != nil || info.Size() == 0 {
			return nil
		}
		st := a.index.Get(remote)
		mtime := info.ModTime().Unix()
		if st != nil && st.LocalHash == sum && !st.Dirty {
			return nil
		}
		a.pushLocal(path, remote, rel, sum, mtime)
		return nil
	})
	a.status = "idle"
}

func (a *Agent) pushLocal(local, remote, rel, sum string, mtime int64) {
	a.status = "uploading " + remote
	cfg := a.cfg.ChunkCfg
	if cfg.Strategy == "" {
		cfg = chunking.DefaultConfig()
	}
	err := a.sess.SyncPut(local, remote, cfg)
	if err != nil {
		log.Printf("[sync] upload %s failed: %v (queued)", remote, err)
		a.queue.Enqueue(PendingOp{Op: "put", LocalPath: local, RemotePath: remote})
		_ = a.queue.Save()
		st := &FileState{RemotePath: remote, LocalRel: rel, LocalHash: sum, LocalMtime: mtime, Dirty: true}
		a.index.Put(st)
		_ = a.index.Save()
		return
	}
	meta, _ := a.ctrl.Metadata(remote)
	hashes := []string{}
	ver := time.Now().UnixNano()
	if meta != nil {
		hashes = meta.ChunkHashes
	}
	a.index.Put(&FileState{
		RemotePath:   remote,
		LocalRel:     rel,
		LocalHash:    sum,
		RemoteHashes: hashes,
		RemoteVer:    ver,
		LocalMtime:   mtime,
		Dirty:        false,
	})
	_ = a.index.Save()
	log.Printf("[sync] uploaded %s", remote)
}

func (a *Agent) flushQueue() {
	ops := a.queue.Snapshot()
	if len(ops) == 0 {
		return
	}
	remaining := make([]PendingOp, 0)
	for _, op := range ops {
		var err error
		switch op.Op {
		case "put":
			if _, serr := os.Stat(op.LocalPath); serr != nil {
				continue
			}
			sum, _ := fileSHA256(op.LocalPath)
			info, _ := os.Stat(op.LocalPath)
			mtime := int64(0)
			if info != nil {
				mtime = info.ModTime().Unix()
			}
			rel, _ := filepath.Rel(a.cfg.LocalRoot, op.LocalPath)
			a.pushLocal(op.LocalPath, op.RemotePath, filepath.ToSlash(rel), sum, mtime)
			if a.index.Get(op.RemotePath) != nil && a.index.Get(op.RemotePath).Dirty {
				err = fmt.Errorf("still dirty")
			}
		case "delete":
			err = a.sess.Delete(op.RemotePath)
		}
		if err != nil {
			remaining = append(remaining, op)
		}
	}
	a.queue.Replace(remaining)
	_ = a.queue.Save()
}

func (a *Agent) tickRemote() {
	a.status = "polling_remote"
	changes, now, err := a.ctrl.SyncChanges(a.index.GetCursor(), a.cfg.RemotePrefix)
	if err != nil {
		log.Printf("[sync] poll: %v", err)
		a.status = "offline"
		return
	}
	a.applyRemoteBatch(changes)
	for _, ch := range changes {
		a.index.SetCursor(ch.Seq)
	}
	if now > a.index.GetCursor() {
		a.index.SetCursor(now)
	}
	_ = a.index.Save()
	a.status = "idle"
}

// applyRemoteBatch coalesces overwrite delete+put pairs so the uploading
// device does not delete its local file before the replacement put lands.
func (a *Agent) applyRemoteBatch(changes []control.SyncChange) {
	skipDelete := map[string]bool{}
	for i, ch := range changes {
		if ch.Op != "delete" {
			continue
		}
		for j := i + 1; j < len(changes); j++ {
			if changes[j].Path == ch.Path && changes[j].Op == "put" {
				skipDelete[ch.Path] = true
				break
			}
		}
	}
	for _, ch := range changes {
		if ch.Op == "delete" && skipDelete[ch.Path] {
			continue
		}
		a.applyRemote(ch)
	}
}

func (a *Agent) applyRemote(ch control.SyncChange) {
	switch ch.Op {
	case "delete":
		// Overwrite is delete+register; if the path still has metadata, skip local wipe.
		if a.ctrl != nil {
			if _, err := a.ctrl.Metadata(ch.Path); err == nil {
				return
			}
		}
		local := a.localFor(ch.Path)
		st := a.index.Get(ch.Path)
		if st != nil && st.Dirty {
			a.keepBoth(local, ch.Path)
		}
		_ = os.Remove(local)
		a.index.Delete(ch.Path)
	case "rename":
		if ch.NewPath == "" {
			return
		}
		from := a.localFor(ch.Path)
		to := a.localFor(ch.NewPath)
		_ = os.MkdirAll(filepath.Dir(to), 0o755)
		_ = os.Rename(from, to)
		if st := a.index.Get(ch.Path); st != nil {
			a.index.Delete(ch.Path)
			st.RemotePath = ch.NewPath
			st.LocalRel = strings.TrimPrefix(ch.NewPath, strings.TrimRight(a.cfg.RemotePrefix, "/")+"/")
			a.index.Put(st)
		}
	case "put":
		local := a.localFor(ch.Path)
		st := a.index.Get(ch.Path)
		if st != nil && st.Dirty {
			a.keepBoth(local, ch.Path)
		} else if st != nil && hashesEqual(st.RemoteHashes, ch.Hashes) {
			st.RemoteVer = ch.Version
			a.index.Put(st)
			return
		}
		_ = os.MkdirAll(filepath.Dir(local), 0o755)
		tmp := local + ".syncing"
		if err := a.sess.Read(ch.Path, tmp); err != nil {
			log.Printf("[sync] download %s: %v", ch.Path, err)
			return
		}
		_ = os.Rename(tmp, local)
		sum, _ := fileSHA256(local)
		info, _ := os.Stat(local)
		mtime := int64(0)
		if info != nil {
			mtime = info.ModTime().Unix()
		}
		rel, _ := filepath.Rel(a.cfg.LocalRoot, local)
		a.index.Put(&FileState{
			RemotePath:   ch.Path,
			LocalRel:     filepath.ToSlash(rel),
			LocalHash:    sum,
			RemoteHashes: ch.Hashes,
			RemoteVer:    ch.Version,
			LocalMtime:   mtime,
			Dirty:        false,
		})
		log.Printf("[sync] downloaded %s", ch.Path)
	}
}

func (a *Agent) keepBoth(local, remote string) {
	if _, err := os.Stat(local); err != nil {
		return
	}
	ext := filepath.Ext(local)
	base := strings.TrimSuffix(local, ext)
	conflict := fmt.Sprintf("%s (conflict-%s)%s", base, a.cfg.DeviceID, ext)
	_ = copyFile(local, conflict)
	log.Printf("[sync] conflict kept local copy at %s", conflict)
	// Upload conflict sibling so the other device can see it.
	rel, err := filepath.Rel(a.cfg.LocalRoot, conflict)
	if err == nil {
		remoteConflict := a.remoteFor(filepath.ToSlash(rel))
		_ = a.sess.SyncPut(conflict, remoteConflict, a.cfg.ChunkCfg)
	}
	_ = remote
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer out.Close()
	_, err = io.Copy(out, in)
	return err
}

func (a *Agent) watchSSE(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		if err := a.consumeSSE(ctx); err != nil {
			log.Printf("[sync] watch reconnect: %v", err)
			time.Sleep(3 * time.Second)
		}
	}
}

func (a *Agent) consumeSSE(ctx context.Context) error {
	u := fmt.Sprintf("%s/v1/sync/watch?since=%d&prefix=%s",
		strings.TrimRight(a.cfg.Gateway, "/"),
		a.index.GetCursor(),
		a.cfg.RemotePrefix,
	)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	token, err := control.LoadToken()
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("watch status %d", resp.StatusCode)
	}
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimPrefix(line, "data: ")
		var ch control.SyncChange
		if err := json.Unmarshal([]byte(payload), &ch); err != nil {
			continue
		}
		a.applyRemote(ch)
		a.index.SetCursor(ch.Seq)
		_ = a.index.Save()
	}
	return sc.Err()
}
