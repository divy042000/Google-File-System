package storage

import (
	//       "log"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
)

// ChunkMetadata stores checksum and version details for a chunk
type ChunkMetadata struct {
	Checksum string `json:"checksum"`
	Version  int    `json:"version"`
}

func WriteChunk(storagePath string, chunkHash string, chunkIndex int32, data []byte) error {
	// Sanitize chunkHash to avoid any unwanted characters
	sanitizedHash := strings.ReplaceAll(chunkHash, "/", "_")

	// Create file names using chunkHash and chunkIndex
	baseName := fmt.Sprintf("%s_%d", sanitizedHash, chunkIndex)
	chunkPath := filepath.Join(storagePath, baseName+".chunk")
	metaPath := filepath.Join(storagePath, baseName+".meta")

	// Ensure the storage directory exists
	if err := os.MkdirAll(storagePath, os.ModePerm); err != nil {
		return fmt.Errorf("failed to create storage directory: %w", err)
	}

	// Compute checksum for integrity verification
	checksum := ComputeChecksum(data)

	// Save chunk data atomically
	if err := AtomicWriteFile(chunkPath, data); err != nil {
		return fmt.Errorf("failed to write chunk data: %w", err)
	}

	version := 1
	if existing, err := LoadMetadata(metaPath); err == nil && existing.Version > 0 {
		version = existing.Version + 1
	}
	metadata := ChunkMetadata{Checksum: checksum, Version: version}
	if err := SaveMetadata(metaPath, metadata); err != nil {
		return fmt.Errorf("failed to save metadata: %w", err)
	}

	return nil
}

// LoadMetadata reads chunk .meta JSON if present.
func LoadMetadata(metaPath string) (ChunkMetadata, error) {
	var meta ChunkMetadata
	b, err := os.ReadFile(metaPath)
	if err != nil {
		return meta, err
	}
	if err := json.Unmarshal(b, &meta); err != nil {
		return meta, err
	}
	return meta, nil
}

// ChunkVersion returns the on-disk version for a chunk (0 if missing).
func ChunkVersion(storagePath, chunkHash string, chunkIndex int32) int {
	sanitizedHash := strings.ReplaceAll(chunkHash, "/", "_")
	baseName := fmt.Sprintf("%s_%d", sanitizedHash, chunkIndex)
	metaPath := filepath.Join(storagePath, baseName+".meta")
	meta, err := LoadMetadata(metaPath)
	if err != nil {
		return 0
	}
	return meta.Version
}





// WriteChunk stores a chunk on disk, generates a checksum, and saves metadata
func ReadChunk(storagePath, chunkHash string, chunkIndex int32) ([]byte, error) {
	// Sanitize chunkHash
	sanitizedHash := strings.ReplaceAll(chunkHash, "/", "_")

	// Construct the chunk file name
	baseName := fmt.Sprintf("%s_%d", sanitizedHash, chunkIndex)
	chunkPath := filepath.Join(storagePath, baseName+".chunk")

	log.Printf("📂 Attempting to read chunk from: %s", chunkPath)

	// Open the chunk file
	file, err := os.Open(chunkPath)
	if err != nil {
		log.Printf("❌ Failed to open chunk file '%s': %v", chunkPath, err)
		return nil, fmt.Errorf("failed to open chunk file: %w", err)
	}
	defer file.Close()

	// Read the contents
	data, err := io.ReadAll(file)
	if err != nil {
		log.Printf("❌ Failed to read chunk data from '%s': %v", chunkPath, err)
		return nil, fmt.Errorf("failed to read chunk data: %w", err)
	}

	log.Printf("✅ Successfully read chunk '%s' (%d bytes)", chunkPath, len(data))
	return data, nil
}



// ComputeChecksum generates an MD5 checksum for chunk integrity verification
func ComputeChecksum(data []byte) string {
	hash := md5.Sum(data)
	return hex.EncodeToString(hash[:])
}

func SaveMetadata(metaPath string, metadata ChunkMetadata) error {
	data, err := json.Marshal(metadata)
	if err != nil {
		return err
	}
	return AtomicWriteFile(metaPath, data)
}

func AtomicWriteFile(filePath string, data []byte) error {
	tempFile := filePath + ".tmp"
	if err := os.WriteFile(tempFile, data, 0644); err != nil {
		return err
	}
	return os.Rename(tempFile, filePath)
}


func DeleteChunkFromDisk(chunkHash string, chunkIndex int32, baseDir string) error {
	chunkID := fmt.Sprintf("%s_%d", strings.ReplaceAll(chunkHash, "/", "_"), chunkIndex)
	chunkPath := filepath.Join(baseDir, chunkID+".chunk")
	metaPath := filepath.Join(baseDir, chunkID+".meta")

	tempChunkPath := chunkPath + ".deleting"
	tempMetaPath := metaPath + ".deleting"

	
	if err := os.Rename(chunkPath, tempChunkPath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to rename chunk file '%s': %v", chunkPath, err)
	}

	if err := os.Rename(metaPath, tempMetaPath); err != nil && !os.IsNotExist(err) {
	
		_ = os.Rename(tempChunkPath, chunkPath)
		return fmt.Errorf("failed to rename metadata file '%s': %v", metaPath, err)
	}

	
	if err := os.Remove(tempChunkPath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to delete temp chunk file '%s': %v", tempChunkPath, err)
	}

	if err := os.Remove(tempMetaPath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to delete temp metadata file '%s': %v", tempMetaPath, err)
	}

	return nil
}



// CleanupTempFiles removes leftover *.tmp and *.deleting files under baseDir.
func CleanupTempFiles(baseDir string) error {
	entries, err := os.ReadDir(baseDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".tmp") && !strings.HasSuffix(name, ".deleting") {
			continue
		}
		path := filepath.Join(baseDir, name)
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

// ListStoredChunks returns a list of all stored chunk IDs in the storage path
func ListStoredChunks(storagePath string) ([]string, error) {
	files, err := os.ReadDir(storagePath)
	if err != nil {
		return nil, fmt.Errorf("failed to list stored chunks: %w", err)
	}

	var chunkIDs []string
	for _, file := range files {
		if filepath.Ext(file.Name()) == ".chunk" { // ✅ Only include chunk files
			chunkID := file.Name()[:len(file.Name())-len(".chunk")] // Remove file extension
			chunkIDs = append(chunkIDs, chunkID)
		}
	}

	return chunkIDs, nil
}
