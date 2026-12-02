package main

import (
    "log"
    "os"
    "chunkserver/server"
)

func main() {
    serverID := os.Getenv("SERVER_ID")
    if serverID == "" {
        serverID = "chunkserver"
    }

    storagePath := os.Getenv("STORAGE_PATH")
    if storagePath == "" {
        storagePath = "/data/chunks"
    }

    selfAddress := os.Getenv("CHUNK_SERVER_ADDRESS")
	if selfAddress == "" {
		if sid := os.Getenv("SERVER_ID"); sid != "" {
			if suffix := os.Getenv("CHUNK_ADDR_SUFFIX"); suffix != "" {
				selfAddress = sid + "." + suffix
			}
		}
	}
	if selfAddress == "" {
		log.Fatal("❌ CHUNK_SERVER_ADDRESS (or SERVER_ID + CHUNK_ADDR_SUFFIX) not set")
	}

    masterAddress := os.Getenv("MASTER_ADDRESS")
    if masterAddress == "" {
        masterAddress = "master-server:50052"
    }

    workerCount := 5

    if err := os.MkdirAll(storagePath, os.ModePerm); err != nil {
        log.Fatalf("❌ Failed to create storage directory: %v", err)
    }

    chunkServer := server.NewChunkServer(serverID, storagePath, masterAddress, selfAddress ,workerCount)
    chunkServer.Start()

    select {}
}
