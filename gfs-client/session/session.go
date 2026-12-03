package session

import (
	"context"
	"fmt"
	"gfs-client/chunking"
	"gfs-client/client"
	"gfs-client/control"
	"gfs-client/metadata"
	"gfs-client/worker"
	"log"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Session is the process-wide ShardFS client.
// Control-plane calls go to the API gateway. Chunk bytes go directly to chunk servers.
type Session struct {
	control *control.Client
	data    *client.Client
	pool    *worker.WorkerPool
}

// Open loads the stored access token and prepares the gateway and chunk clients.
func Open(gateway string) (*Session, error) {
	if gateway == "" {
		return nil, fmt.Errorf("gateway URL is required via --gateway or GATEWAY_URL")
	}
	token, err := control.LoadToken()
	if err != nil {
		return nil, err
	}
	data := client.NewDataClient()
	return &Session{
		control: control.New(gateway, token),
		data:    data,
		pool:    worker.NewWorkerPool(data, 10),
	}, nil
}

func (s *Session) Close() {
	if s == nil {
		return
	}
	if s.pool != nil {
		s.pool.Close()
	}
	if s.data != nil {
		s.data.Close()
	}
}

// SyncPut uploads localPath to remotePath, replacing any existing remote file.
func (s *Session) SyncPut(localPath, remotePath string, cfg chunking.Config) error {
	return s.writeWith(localPath, remotePath, cfg, true)
}

// Write chunks localPath with FastCDC and stores it at remotePath.
func (s *Session) Write(localPath, remotePath string, cfg chunking.Config) error {
	return s.writeWith(localPath, remotePath, cfg, false)
}

func (s *Session) writeWith(localPath, remotePath string, cfg chunking.Config, overwrite bool) error {
	remotePath, err := canonicalRemote(remotePath)
	if err != nil {
		return err
	}
	info, err := os.Stat(localPath)
	if err != nil {
		return fmt.Errorf("stat %q: %w", localPath, err)
	}
	if info.IsDir() {
		return fmt.Errorf("%q is a directory", localPath)
	}
	if info.Size() == 0 {
		return fmt.Errorf("cannot upload empty file %q", localPath)
	}
	if err := cfg.Validate(); err != nil {
		return err
	}

	log.Printf("[session] chunker %s (min=%d MiB avg=%d MiB max=%d MiB) remote=%s",
		cfg.Strategy, cfg.MinSize/chunking.MiB, cfg.AvgSize/chunking.MiB, cfg.MaxSize/chunking.MiB, remotePath)

	descriptors, err := chunking.ScanFile(context.Background(), localPath, cfg)
	if err != nil {
		return fmt.Errorf("chunk file: %w", err)
	}
	chunkSizes := make([]int64, len(descriptors))
	chunkHashes := make([]string, len(descriptors))
	var totalSize int64
	for i, desc := range descriptors {
		chunkSizes[i] = desc.Size
		chunkHashes[i] = desc.Hash
		totalSize += desc.Size
	}
	meta := metadata.NewFileMetadata(remotePath, totalSize, chunkSizes, chunkHashes, "")
	req := control.RegisterRequest{
		FileName:        meta.FileName,
		FileFormat:      meta.FileFormat,
		TotalSize:       meta.TotalSize,
		ChunkCount:      int32(meta.ChunkCount),
		ChunkSizes:      meta.ChunkSizes,
		ChunkHashes:     meta.ChunkHashes,
		Timestamp:       meta.Timestamp,
		Priority:        int32(meta.Priority),
		RedundancyLevel: int32(meta.RedundancyLevel),
		CompressionUsed: meta.CompressionUsed,
	}
	var reg *control.FileResult
	if overwrite {
		reg, err = s.control.Overwrite(req)
		if err != nil {
			// Fall back to register when file does not exist yet.
			reg, err = s.control.Register(req)
		}
	} else {
		reg, err = s.control.Register(req)
	}
	if err != nil {
		return fmt.Errorf("register %s: %w", remotePath, err)
	}
	if reg.Capability == "" || reg.FileID == "" {
		return fmt.Errorf("gateway register response missing file id or capability")
	}
	log.Printf("[session] registered %s as %s", remotePath, reg.FileID)

	placed, err := placements(reg.Assignments)
	if err != nil {
		return err
	}
	lease := newCapabilityLease(reg.Capability, reg.FileID, remotePath, "write", s.control.Capability)
	return s.upload(localPath, reg.FileID, lease, descriptors, placed, totalSize)
}

// Read fetches remotePath through the gateway and writes the verified bytes to dest.
func (s *Session) Read(remotePath, dest string) error {
	remotePath, err := canonicalRemote(remotePath)
	if err != nil {
		return err
	}
	meta, err := s.control.Metadata(remotePath)
	if err != nil {
		return fmt.Errorf("metadata %s: %w", remotePath, err)
	}
	if meta.Capability == "" || meta.FileID == "" {
		return fmt.Errorf("gateway metadata response missing file id or capability")
	}
	if meta.ChunkCount <= 0 {
		return fmt.Errorf("no chunks for %s", remotePath)
	}
	if err := os.MkdirAll(filepath.Dir(dest), os.ModePerm); err != nil {
		return fmt.Errorf("create destination directory: %w", err)
	}
	log.Printf("[session] metadata %s chunks=%d size=%d", remotePath, meta.ChunkCount, meta.TotalSize)
	lease := newCapabilityLease(meta.Capability, meta.FileID, remotePath, "read", s.control.Capability)
	return s.streamRead(dest, meta, lease)
}

// Append adds the bytes in localPath to the file at remotePath.
// localPath is only the new bytes on disk. Those bytes are chunked with FastCDC,
// extended on the master through the gateway, and uploaded with the returned write capability.
func (s *Session) Append(remotePath, localPath string) error {
	remotePath, err := canonicalRemote(remotePath)
	if err != nil {
		return err
	}
	info, err := os.Stat(localPath)
	if err != nil {
		return fmt.Errorf("stat %q: %w", localPath, err)
	}
	if info.IsDir() {
		return fmt.Errorf("%q is a directory", localPath)
	}
	if info.Size() == 0 {
		return fmt.Errorf("cannot append empty file %q", localPath)
	}

	meta, err := s.control.Metadata(remotePath)
	if err != nil {
		return fmt.Errorf("metadata %s: %w", remotePath, err)
	}
	if meta.FileID == "" {
		return fmt.Errorf("gateway metadata response missing file id")
	}

	cfg, err := chunking.ConfigFromEnv()
	if err != nil {
		return err
	}
	descriptors, err := chunking.ScanFile(context.Background(), localPath, cfg)
	if err != nil {
		return fmt.Errorf("chunk file: %w", err)
	}
	if _, _, err := extendedManifest(meta, descriptors); err != nil {
		return err
	}
	chunkSizes := make([]int64, len(descriptors))
	chunkHashes := make([]string, len(descriptors))
	var added int64
	for i, desc := range descriptors {
		chunkSizes[i] = desc.Size
		chunkHashes[i] = desc.Hash
		added += desc.Size
	}
	reg, err := s.control.Append(control.AppendRequest{
		FileName:    remotePath,
		TotalSize:   added,
		ChunkCount:  int32(len(descriptors)),
		ChunkSizes:  chunkSizes,
		ChunkHashes: chunkHashes,
	})
	if err != nil {
		return fmt.Errorf("append %s: %w", remotePath, err)
	}
	if reg.Capability == "" || reg.FileID == "" {
		return fmt.Errorf("gateway append response missing file id or capability")
	}
	placed, err := placements(reg.Assignments)
	if err != nil {
		return err
	}
	descriptors = alignNewChunks(descriptors, placed)
	log.Printf("[session] append %s file=%s new chunks=%d (%d bytes)", remotePath, reg.FileID, len(descriptors), added)
	lease := newCapabilityLease(reg.Capability, reg.FileID, remotePath, "write", s.control.Capability)
	return s.upload(localPath, reg.FileID, lease, descriptors, placed, added)
}

// alignNewChunks shifts local chunk indexes onto the assignment keys returned
// for the new chunks. Offsets stay relative to the local file of new bytes.
func alignNewChunks(descriptors []chunking.Descriptor, placed map[int]placedChunk) []chunking.Descriptor {
	if len(descriptors) == 0 || len(placed) == 0 {
		return descriptors
	}
	minKey := -1
	for idx := range placed {
		if minKey < 0 || idx < minKey {
			minKey = idx
		}
	}
	delta := minKey - descriptors[0].Index
	if delta == 0 {
		return descriptors
	}
	out := make([]chunking.Descriptor, len(descriptors))
	copy(out, descriptors)
	for i := range out {
		out[i].Index += delta
	}
	return out
}

// extendedManifest combines the stored manifest with chunks of the new bytes.
// Existing chunk sizes are not in the metadata response, so this reports only the
// combined size and chunk count.
func extendedManifest(meta *control.FileResult, added []chunking.Descriptor) (int64, int32, error) {
	if meta.ChunkCount < 0 || (len(meta.ChunkHashes) > 0 && len(meta.ChunkHashes) != int(meta.ChunkCount)) {
		return 0, 0, fmt.Errorf("manifest chunk count %d does not match %d hashes", meta.ChunkCount, len(meta.ChunkHashes))
	}
	if len(added) == 0 {
		return 0, 0, fmt.Errorf("append produced no chunks")
	}
	var addedBytes int64
	for _, desc := range added {
		if desc.Size <= 0 || desc.Hash == "" {
			return 0, 0, fmt.Errorf("chunk %d is missing size or hash", desc.Index)
		}
		addedBytes += desc.Size
	}
	return meta.TotalSize + addedBytes, meta.ChunkCount + int32(len(added)), nil
}

// List returns files visible to the current access token.
func (s *Session) List() ([]control.ListedFile, error) {
	var last error
	for attempt := 1; attempt <= 3; attempt++ {
		files, err := s.control.List()
		if err == nil {
			return files, nil
		}
		last = err
		log.Printf("[session] list attempt %d: %v", attempt, err)
		if attempt < 3 {
			time.Sleep(2 * time.Second)
		}
	}
	return nil, fmt.Errorf("list: %w", last)
}

func (s *Session) Mkdir(remotePath string) error {
	remotePath, err := canonicalRemote(remotePath)
	if err != nil {
		return err
	}
	return s.control.Mkdir(remotePath)
}

func (s *Session) Rmdir(remotePath string) error {
	remotePath, err := canonicalRemote(remotePath)
	if err != nil {
		return err
	}
	return s.control.Rmdir(remotePath)
}

func (s *Session) Rename(from, to string) error {
	from, err := canonicalRemote(from)
	if err != nil {
		return err
	}
	to, err = canonicalRemote(to)
	if err != nil {
		return err
	}
	return s.control.Rename(from, to)
}

func (s *Session) ListDir(remotePath string) (map[string]any, error) {
	if remotePath == "" {
		remotePath = "/"
	}
	if remotePath != "/" {
		var err error
		remotePath, err = canonicalRemote(remotePath)
		if err != nil {
			return nil, err
		}
	}
	return s.control.ListDir(remotePath)
}

// Delete removes remotePath through the gateway.
func (s *Session) Delete(remotePath string) error {
	remotePath, err := canonicalRemote(remotePath)
	if err != nil {
		return err
	}
	var last error
	for attempt := 1; attempt <= 3; attempt++ {
		last = s.control.Delete(remotePath)
		if last == nil {
			log.Printf("[session] deleted %s", remotePath)
			return nil
		}
		log.Printf("[session] delete %s attempt %d: %v", remotePath, attempt, last)
		if attempt < 3 {
			time.Sleep(2 * time.Second)
		}
	}
	return fmt.Errorf("delete %s: %w", remotePath, last)
}

type placedChunk struct {
	leader    string
	hash      string
	index     int32
	follower1 string
	follower2 string
}

func placements(in map[string]control.Assignment) (map[int]placedChunk, error) {
	out := make(map[int]placedChunk, len(in))
	for key, assignment := range in {
		var idx int
		if _, err := fmt.Sscan(key, &idx); err != nil {
			return nil, fmt.Errorf("bad assignment key %q", key)
		}
		var f1, f2 string
		if len(assignment.Replicas) > 0 {
			f1 = assignment.Replicas[0]
		}
		if len(assignment.Replicas) > 1 {
			f2 = assignment.Replicas[1]
		}
		out[idx] = placedChunk{
			leader: assignment.Leader, hash: assignment.ChunkHash, index: assignment.ChunkIndex,
			follower1: f1, follower2: f2,
		}
	}
	return out, nil
}

func (s *Session) upload(localPath, fileID string, lease *capabilityLease, descriptors []chunking.Descriptor, placed map[int]placedChunk, totalSize int64) error {
	errChan := make(chan error, len(descriptors))
	go func() {
		for _, desc := range descriptors {
			assignment, ok := placed[desc.Index]
			if !ok || assignment.leader == "" {
				errChan <- fmt.Errorf("missing chunk assignment for chunk %d", desc.Index)
				continue
			}
			chunkHash := assignment.hash
			if chunkHash == "" {
				chunkHash = desc.Hash
			}
			chunkIndex := int32(desc.Index)
			if assignment.index != 0 {
				chunkIndex = assignment.index
			}
			s.pool.Submit(&worker.UploadChunkTask{
				FileID:          fileID,
				ChunkServerAddr: assignment.leader,
				ChunkIndex:      chunkIndex,
				FilePath:        localPath,
				Offset:          desc.Offset,
				Size:            desc.Size,
				Follower1:       assignment.follower1,
				Follower2:       assignment.follower2,
				ChunkHash:       chunkHash,
				CapabilityFunc:  lease.current,
				Retries:         3,
				ErrChan:         errChan,
			})
		}
	}()

	var first error
	for i := 0; i < len(descriptors); i++ {
		if err := <-errChan; err != nil {
			log.Printf("[session] upload error: %v", err)
			if first == nil {
				first = err
			}
		}
	}
	if first != nil {
		return fmt.Errorf("upload completed with errors: %w", first)
	}
	log.Printf("[session] write complete (%d chunks, %d bytes)", len(descriptors), totalSize)
	return nil
}

const reorderWindow = 4

func (s *Session) streamRead(dest string, meta *control.FileResult, lease *capabilityLease) error {
	assigns := map[int32]control.Assignment{}
	for key, a := range meta.Assignments {
		var idx int32
		if _, err := fmt.Sscan(key, &idx); err != nil {
			return fmt.Errorf("bad assignment key %q", key)
		}
		assigns[idx] = a
	}
	tmpPath := fmt.Sprintf("%s.shardfs-tmp-%d", dest, time.Now().UnixNano())
	out, err := os.Create(tmpPath)
	if err != nil {
		return fmt.Errorf("create %q: %w", tmpPath, err)
	}
	var failureMap sync.Map
	written, err := writeInOrder(out, meta.ChunkCount, reorderWindow, func(index int32) ([]byte, error) {
		return s.fetchChunk(meta, assigns, index, lease, &failureMap)
	})
	if cerr := out.Close(); err == nil && cerr != nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if meta.TotalSize > 0 && written != meta.TotalSize {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("reassembled size mismatch: expected %d bytes, wrote %d", meta.TotalSize, written)
	}
	_ = os.Remove(dest)
	if err := os.Rename(tmpPath, dest); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("finalize %q: %w", dest, err)
	}
	log.Printf("[session] read complete (%d bytes) -> %s", written, dest)
	return nil
}

func writeInOrder(out interface{ Write([]byte) (int, error) }, count int32, window int, fetch func(int32) ([]byte, error)) (int64, error) {
	if window < 1 {
		window = 1
	}
	type chunkResult struct {
		index int32
		data  []byte
		err   error
	}
	results := make(chan chunkResult, window)
	var nextStart, nextWrite int32
	inFlight := 0
	pending := map[int32][]byte{}
	var written int64
	var first error

	start := func(index int32) {
		inFlight++
		nextStart++
		go func() {
			data, err := fetch(index)
			results <- chunkResult{index: index, data: data, err: err}
		}()
	}

	for nextWrite < count {
		for first == nil && inFlight < window && nextStart < count {
			start(nextStart)
		}
		if inFlight == 0 {
			break
		}
		res := <-results
		inFlight--
		if res.err != nil {
			if first == nil {
				first = res.err
			}
			continue
		}
		pending[res.index] = res.data
		for first == nil {
			data, ok := pending[nextWrite]
			if !ok {
				break
			}
			n, err := out.Write(data)
			delete(pending, nextWrite)
			if err != nil {
				first = fmt.Errorf("write chunk %d: %w", nextWrite, err)
				break
			}
			written += int64(n)
			nextWrite++
		}
	}
	for inFlight > 0 {
		<-results
		inFlight--
	}
	if first != nil {
		return written, first
	}
	if nextWrite != count {
		return written, fmt.Errorf("missing chunk %d during assembly", nextWrite)
	}
	return written, nil
}

func (s *Session) fetchChunk(meta *control.FileResult, assigns map[int32]control.Assignment, index int32, lease *capabilityLease, failureMap *sync.Map) ([]byte, error) {
	assignment, ok := assigns[index]
	if !ok {
		return nil, fmt.Errorf("missing metadata assignment for chunk %d", index)
	}
	chunkIndex := index
	if assignment.ChunkIndex != 0 {
		chunkIndex = assignment.ChunkIndex
	}
	chunkHash := ""
	if int(index) < len(meta.ChunkHashes) && meta.ChunkHashes[index] != "" {
		chunkHash = meta.ChunkHashes[index]
	} else {
		chunkHash = assignment.ChunkHash
	}
	try := func(addr string, retries int) []byte {
		if addr == "" {
			return nil
		}
		if _, failed := failureMap.Load(addr); failed {
			return nil
		}
		resultChan := make(chan []byte, 1)
		s.pool.Submit(&worker.DownloadChunkTask{
			ChunkServerAddr: addr,
			ChunkHash:       chunkHash,
			ChunkIndex:      chunkIndex,
			Retries:         retries,
			CapabilityFunc:  lease.current,
			FileID:          meta.FileID,
			ResultChan:      resultChan,
		})
		data := <-resultChan
		if data == nil {
			failureMap.Store(addr, true)
			return nil
		}
		if len(chunkHash) == 64 && !chunking.VerifyHash(data, chunkHash) {
			log.Printf("[session] chunk %d hash mismatch from %s", chunkIndex, addr)
			failureMap.Store(addr, true)
			return nil
		}
		return data
	}
	if data := try(assignment.Leader, 1); data != nil {
		return data, nil
	}
	for _, replica := range assignment.Replicas {
		if data := try(replica, 2); data != nil {
			return data, nil
		}
	}
	return nil, fmt.Errorf("all servers failed for chunk %d (hash=%s)", index, chunkHash)
}

func canonicalRemote(raw string) (string, error) {
	raw = strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	if raw == "" {
		return "", fmt.Errorf("remote path is required")
	}
	if strings.Contains(raw, ":") {
		return "", fmt.Errorf("remote path must be a logical path such as /data/team-a/report.pdf")
	}
	if !strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("remote path must start with /")
	}
	cleaned := path.Clean(raw)
	if cleaned == "/" || strings.Contains(cleaned, "..") {
		return "", fmt.Errorf("remote path must name a file")
	}
	return cleaned, nil
}
