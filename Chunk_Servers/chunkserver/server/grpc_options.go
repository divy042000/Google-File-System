package server

import "google.golang.org/grpc"

// maxGRPCMsgSize is the largest gRPC message a chunk server will send or accept.
// It accommodates unary DownloadChunk / SendChunk payloads for content-defined
// chunks of up to 256 MiB plus protobuf framing overhead.
const maxGRPCMsgSize = 268 * 1024 * 1024

// newGRPCServer builds the chunk server's gRPC server with the raised message limits.
// It is shared by Start() and the tests so both exercise the same configuration.
func newGRPCServer() *grpc.Server {
	return grpc.NewServer(
		grpc.MaxRecvMsgSize(maxGRPCMsgSize),
		grpc.MaxSendMsgSize(maxGRPCMsgSize),
	)
}
