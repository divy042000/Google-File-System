package client

import "testing"

func TestChunkConnectionsAreReused(t *testing.T) {
	c := NewDataClient()
	defer c.Close()
	first, err := c.chunkConn("127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	second, err := c.chunkConn("127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatal("chunk server connection was dialed twice")
	}
	other, err := c.chunkConn("127.0.0.1:2")
	if err != nil {
		t.Fatal(err)
	}
	if other == first {
		t.Fatal("different chunk servers shared one connection")
	}
}
