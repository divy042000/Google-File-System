package server

import (
	"context"
	"fmt"
	"path"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const directoriesCollection = "directories"

// DirectoryDoc is a first-class namespace entry (GFS-style directory).
type DirectoryDoc struct {
	Path      string `bson:"_id"`
	ClientID  string `bson:"client_id"`
	CreatedAt int64  `bson:"created_at"`
}

func normalizeDirPath(p string) (string, error) {
	p = strings.TrimSpace(p)
	if p == "" {
		return "", fmt.Errorf("path required")
	}
	if !strings.HasPrefix(p, "/") {
		return "", fmt.Errorf("path must be absolute")
	}
	cleaned := path.Clean(p)
	if cleaned != "/" && strings.HasSuffix(cleaned, "/") {
		cleaned = strings.TrimSuffix(cleaned, "/")
	}
	return cleaned, nil
}

func (ms *MasterServer) Mkdir(ctx context.Context, dirPath, clientID string) error {
	if err := ms.ensurePrimary(); err != nil {
		return err
	}
	dirPath, err := normalizeDirPath(dirPath)
	if err != nil {
		return err
	}
	if dirPath == "/" {
		return nil
	}
	// Ensure parents exist.
	parts := strings.Split(strings.Trim(dirPath, "/"), "/")
	cur := ""
	for _, part := range parts {
		cur += "/" + part
		_, err := ms.db.Collection(directoriesCollection).UpdateOne(ctx,
			bson.M{"_id": cur},
			bson.M{"$setOnInsert": DirectoryDoc{
				Path:      cur,
				ClientID:  clientID,
				CreatedAt: time.Now().Unix(),
			}},
			options.Update().SetUpsert(true),
		)
		if err != nil {
			return err
		}
	}
	_ = ms.appendEvent(ctx, EventDirCreated, DirectoryDoc{Path: dirPath, ClientID: clientID, CreatedAt: time.Now().Unix()})
	return nil
}

func (ms *MasterServer) Rmdir(ctx context.Context, dirPath, clientID string) error {
	if err := ms.ensurePrimary(); err != nil {
		return err
	}
	dirPath, err := normalizeDirPath(dirPath)
	if err != nil {
		return err
	}
	if dirPath == "/" {
		return fmt.Errorf("cannot remove root")
	}
	prefix := dirPath + "/"
	// Refuse if child dirs or files exist.
	n, err := ms.db.Collection(directoriesCollection).CountDocuments(ctx, bson.M{
		"_id": bson.M{"$regex": "^" + escapeRegex(prefix)},
	})
	if err != nil {
		return err
	}
	if n > 0 {
		return fmt.Errorf("directory not empty (subdirs)")
	}
	fileQ := bson.M{"file_name": bson.M{"$regex": "^" + escapeRegex(prefix)}}
	if clientID != "" {
		fileQ["client_id"] = clientID
	}
	fn, err := ms.db.Collection("file_metadata").CountDocuments(ctx, fileQ)
	if err != nil {
		return err
	}
	if fn > 0 {
		return fmt.Errorf("directory not empty (files)")
	}
	res, err := ms.db.Collection(directoriesCollection).DeleteOne(ctx, bson.M{"_id": dirPath})
	if err != nil {
		return err
	}
	if res.DeletedCount == 0 {
		return mongo.ErrNoDocuments
	}
	_ = ms.appendEvent(ctx, EventDirDeleted, DirectoryDoc{Path: dirPath, ClientID: clientID})
	return nil
}

func (ms *MasterServer) RenamePath(ctx context.Context, from, to, clientID string) error {
	if err := ms.ensurePrimary(); err != nil {
		return err
	}
	from, err := normalizeDirPath(from)
	if err != nil {
		return err
	}
	to, err = normalizeDirPath(to)
	if err != nil {
		return err
	}
	if from == to {
		return nil
	}
	// Directory rename
	var dir DirectoryDoc
	err = ms.db.Collection(directoriesCollection).FindOne(ctx, bson.M{"_id": from}).Decode(&dir)
	if err == nil {
		if err := ms.Mkdir(ctx, path.Dir(to), clientID); err != nil {
			return err
		}
		_, err = ms.db.Collection(directoriesCollection).DeleteOne(ctx, bson.M{"_id": from})
		if err != nil {
			return err
		}
		dir.Path = to
		_, err = ms.db.Collection(directoriesCollection).InsertOne(ctx, DirectoryDoc{
			Path: to, ClientID: clientID, CreatedAt: time.Now().Unix(),
		})
		if err != nil {
			return err
		}
		// Move nested dirs
		cur, err := ms.db.Collection(directoriesCollection).Find(ctx, bson.M{
			"_id": bson.M{"$regex": "^" + escapeRegex(from+"/")},
		})
		if err != nil {
			return err
		}
		defer cur.Close(ctx)
		for cur.Next(ctx) {
			var child DirectoryDoc
			if cur.Decode(&child) != nil {
				continue
			}
			newPath := to + strings.TrimPrefix(child.Path, from)
			_, _ = ms.db.Collection(directoriesCollection).DeleteOne(ctx, bson.M{"_id": child.Path})
			child.Path = newPath
			_, _ = ms.db.Collection(directoriesCollection).InsertOne(ctx, child)
		}
	}
	// File rename (exact match or under prefix)
	q := bson.M{"file_name": from}
	if clientID != "" {
		q["client_id"] = clientID
	}
	var meta FileMetadata
	err = ms.db.Collection("file_metadata").FindOne(ctx, q).Decode(&meta)
	if err == nil {
		meta.FileName = to
		_, err = ms.db.Collection("file_metadata").ReplaceOne(ctx, bson.M{"_id": meta.ID}, meta)
		if err != nil {
			return err
		}
		ms.dataManager.fileMetadata.Lock()
		ms.dataManager.fileMetadata.m[meta.ID] = meta
		ms.dataManager.fileMetadata.Unlock()
		oldKey := fmt.Sprintf("%s_%s", meta.ClientId, from)
		newKey := fmt.Sprintf("%s_%s", meta.ClientId, to)
		ms.dataManager.clientFileMap.Lock()
		delete(ms.dataManager.clientFileMap.m, oldKey)
		ms.dataManager.clientFileMap.m[newKey] = meta.ID
		ms.dataManager.clientFileMap.Unlock()
		_ = ms.appendEvent(ctx, EventFileRegistered, meta)
		return nil
	}
	// Prefix rename for files under a directory
	prefix := from + "/"
	cur, err := ms.db.Collection("file_metadata").Find(ctx, bson.M{
		"file_name": bson.M{"$regex": "^" + escapeRegex(prefix)},
	})
	if err != nil {
		return err
	}
	defer cur.Close(ctx)
	for cur.Next(ctx) {
		var fm FileMetadata
		if cur.Decode(&fm) != nil {
			continue
		}
		fm.FileName = to + strings.TrimPrefix(fm.FileName, from)
		_, _ = ms.db.Collection("file_metadata").ReplaceOne(ctx, bson.M{"_id": fm.ID}, fm)
		_ = ms.appendEvent(ctx, EventFileRegistered, fm)
	}
	_ = ms.appendEvent(ctx, EventPathRenamed, bson.M{"from": from, "to": to, "client_id": clientID})
	ms.recordSyncEvent("rename", from, to, clientID, "", time.Now().UnixNano(), 0, nil)
	return nil
}

// ListDir returns child directories and files under path (non-recursive).
func (ms *MasterServer) ListDir(ctx context.Context, dirPath, clientID string) (dirs []string, files []ListedName, err error) {
	dirPath, err = normalizeDirPath(dirPath)
	if err != nil {
		return nil, nil, err
	}
	prefix := dirPath
	if prefix != "/" {
		prefix = dirPath + "/"
	} else {
		prefix = "/"
	}

	dcur, err := ms.db.Collection(directoriesCollection).Find(ctx, bson.M{})
	if err != nil {
		return nil, nil, err
	}
	defer dcur.Close(ctx)
	seenDirs := map[string]bool{}
	for dcur.Next(ctx) {
		var d DirectoryDoc
		if dcur.Decode(&d) != nil {
			continue
		}
		child, ok := immediateChild(prefix, d.Path)
		if !ok || seenDirs[child] {
			continue
		}
		seenDirs[child] = true
		dirs = append(dirs, child)
	}

	fq := bson.M{}
	if clientID != "" {
		fq["client_id"] = clientID
	}
	fcur, err := ms.db.Collection("file_metadata").Find(ctx, fq)
	if err != nil {
		return nil, nil, err
	}
	defer fcur.Close(ctx)
	seenFiles := map[string]bool{}
	for fcur.Next(ctx) {
		var fm FileMetadata
		if fcur.Decode(&fm) != nil {
			continue
		}
		child, ok := immediateChild(prefix, fm.FileName)
		if !ok || seenFiles[child] {
			continue
		}
		// Skip if this child is actually a deeper path component that is a dir listing
		if strings.Contains(strings.TrimPrefix(fm.FileName, prefix), "/") {
			// file deeper than one level — only emit as file if exact child file
			rest := strings.TrimPrefix(fm.FileName, prefix)
			if strings.Contains(rest, "/") {
				continue
			}
		}
		seenFiles[child] = true
		files = append(files, ListedName{Name: child, FileID: fm.ID, Size: fm.TotalSize, Chunks: fm.ChunkCount})
	}
	return dirs, files, nil
}

// ListedName is a file entry in a directory listing.
type ListedName struct {
	Name   string `json:"name"`
	FileID string `json:"file_id"`
	Size   int64  `json:"size"`
	Chunks int32  `json:"chunks"`
}

func immediateChild(prefix, full string) (string, bool) {
	if prefix == "/" {
		if !strings.HasPrefix(full, "/") || full == "/" {
			return "", false
		}
		rest := strings.TrimPrefix(full, "/")
		if rest == "" {
			return "", false
		}
		if i := strings.IndexByte(rest, '/'); i >= 0 {
			return "/" + rest[:i], true
		}
		return "/" + rest, true
	}
	if full == prefix {
		return "", false
	}
	if !strings.HasPrefix(full, prefix) {
		return "", false
	}
	rest := strings.TrimPrefix(full, prefix)
	if rest == "" {
		return "", false
	}
	if i := strings.IndexByte(rest, '/'); i >= 0 {
		return prefix + rest[:i], true
	}
	return prefix + rest, true
}

func escapeRegex(s string) string {
	replacer := strings.NewReplacer(
		`.`, `\.`, `+`, `\+`, `*`, `\*`, `?`, `\?`, `^`, `\^`, `$`, `\$`,
		`(`, `\(`, `)`, `\)`, `[`, `\[`, `]`, `\]`, `{`, `\{`, `}`, `\}`, `|`, `\|`,
	)
	return replacer.Replace(s)
}

const (
	EventDirCreated  = "DirCreated"
	EventDirDeleted  = "DirDeleted"
	EventPathRenamed = "PathRenamed"
)
