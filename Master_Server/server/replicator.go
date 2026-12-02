package server

import (
	"context"
	"io"
	"log"
	"strconv"
	"time"

	pb "master_server/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func (ms *MasterServer) GetMasterInfo(ctx context.Context, _ *pb.GetMasterInfoRequest) (*pb.GetMasterInfoResponse, error) {
	seq := uint64(0)
	if ms.eventLog != nil {
		seq = ms.eventLog.LastSeq()
	}
	epoch := int64(0)
	if ms.lease != nil {
		epoch = ms.lease.Epoch()
	}
	return &pb.GetMasterInfoResponse{
		Role:        ms.Role(),
		PrimaryAddr: ms.currentPrimaryAddr(),
		Epoch:       epoch,
		NodeId:      ms.nodeID,
		LastSeq:     seq,
	}, nil
}

func (ms *MasterServer) SubscribeEvents(req *pb.SubscribeEventsRequest, stream pb.HASubscribeStream) error {
	if ms.eventLog == nil {
		return status.Error(codes.Unavailable, "event log not ready")
	}
	ctx := stream.Context()
	from := req.FromSeq
	if from == 0 {
		from = 1
	}
	events, err := ms.eventLog.ReadFrom(ctx, from)
	if err != nil {
		return err
	}
	nextLive := from
	for _, ev := range events {
		if err := stream.Send(ev.ToProto().ToDynamic()); err != nil {
			return err
		}
		nextLive = ev.Seq + 1
	}
	id, ch := ms.eventLog.Subscribe(nextLive)
	defer ms.eventLog.Unsubscribe(id)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev, ok := <-ch:
			if !ok {
				return nil
			}
			if err := stream.Send(ev.ToProto().ToDynamic()); err != nil {
				return err
			}
		}
	}
}

func (ms *MasterServer) catchUpFromLog(ctx context.Context) error {
	last := ms.appliedSeq()
	if last == 0 {
		snap, err := ms.loadLatestSnapshot(ctx)
		if err != nil {
			return err
		}
		if snap != nil {
			ms.restoreSnapshot(snap)
			last = snap.Seq
		}
	}
	events, err := ms.eventLog.ReadFrom(ctx, last+1)
	if err != nil {
		return err
	}
	for _, ev := range events {
		if err := ms.applyEvent(ctx, ev); err != nil {
			return err
		}
	}
	return nil
}

func (ms *MasterServer) metadataLag() uint64 {
	if ms.eventLog == nil {
		return 0
	}
	head := ms.eventLog.LoadHeadSeq(context.Background())
	applied := ms.appliedSeq()
	if head <= applied {
		return 0
	}
	return head - applied
}

func (ms *MasterServer) tryPromote() bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := ms.catchUpFromLog(ctx); err != nil {
		log.Printf("⚠️ catch-up before promote failed: %v", err)
		return false
	}
	maxLag := uint64(50)
	if v := envOr("MAX_LAG", ""); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			maxLag = n
		}
	}
	if lag := ms.metadataLag(); lag > maxLag {
		log.Printf("⚠️ refusing promotion, lag=%d max=%d", lag, maxLag)
		return false
	}
	expired, err := ms.lease.Expired(ctx)
	if err != nil || !expired {
		return false
	}
	ok, epoch, err := ms.lease.AcquireOrRenew(ctx, true)
	if err != nil || !ok {
		return false
	}
	ms.setRole(RolePrimary)
	ms.primaryAddr = ms.advertiseAddr
	if err := ms.rebuildChunkRefsFromMetadata(context.Background()); err != nil {
		log.Printf("⚠️ rebuild chunk refs after promote: %v", err)
	}
	log.Printf("👑 promoted to primary epoch=%d", epoch)
	return true
}

func (ms *MasterServer) renewLeaseLoop() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		if !ms.IsPrimary() {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		ok, _, err := ms.lease.AcquireOrRenew(ctx, false)
		cancel()
		if err != nil || !ok {
			log.Printf("⚠️ lease renew failed: %v held=%v", err, ok)
			ms.stepDown("lease renew failed")
		}
	}
}

func (ms *MasterServer) runStandbyLoop() {
	for {
		if ms.IsPrimary() {
			time.Sleep(time.Second)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		_ = ms.catchUpFromLog(ctx)
		cancel()

		if ms.tryPromote() {
			continue
		}

		addr := ms.currentPrimaryAddr()
		if addr == "" || addr == ms.advertiseAddr {
			time.Sleep(2 * time.Second)
			continue
		}
		if err := ms.followPrimary(addr); err != nil {
			log.Printf("⚠️ follow primary %s: %v", addr, err)
			time.Sleep(2 * time.Second)
		}
	}
}

func (ms *MasterServer) followPrimary(addr string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	conn, err := grpc.DialContext(ctx, addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		return err
	}
	defer conn.Close()

	from := ms.appliedSeq() + 1
	sctx, scancel := context.WithCancel(context.Background())
	defer scancel()
	stream, err := pb.NewMasterHAClient(conn).SubscribeEvents(sctx, &pb.SubscribeEventsRequest{FromSeq: from})
	if err != nil {
		return err
	}
	log.Printf("📡 following primary %s from seq=%d", addr, from)
	for {
		if ms.IsPrimary() {
			return nil
		}
		msg, err := pb.RecvMasterEvent(stream)
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		ev := EventDoc{
			Seq:        msg.Seq,
			Epoch:      msg.Epoch,
			Type:       msg.Type,
			OccurredAt: msg.OccurredAt,
			Payload:    msg.Payload,
			Checksum:   msg.Checksum,
		}
		actx, acancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := ms.applyEvent(actx, ev); err != nil {
			acancel()
			return err
		}
		acancel()
	}
}
