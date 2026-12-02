package server

import (
	"context"
	"log"
	"os"
	"time"

	pb "master_server/proto"
)

const (
	RolePrimary = "primary"
	RoleStandby = "standby"
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func (ms *MasterServer) Role() string {
	v := ms.role.Load()
	if v == nil {
		return RoleStandby
	}
	return v.(string)
}

func (ms *MasterServer) setRole(role string) {
	ms.role.Store(role)
}

func (ms *MasterServer) IsPrimary() bool {
	return ms.Role() == RolePrimary
}

func (ms *MasterServer) currentPrimaryAddr() string {
	if ms.IsPrimary() {
		return ms.advertiseAddr
	}
	if ms.lease != nil {
		if addr := ms.lease.HolderAddr(); addr != "" {
			return addr
		}
	}
	if ms.primaryAddr != "" {
		return ms.primaryAddr
	}
	return envOr("PRIMARY_ADDR", "master_server_container:50052")
}

func (ms *MasterServer) notPrimaryErr() error {
	return pb.NotPrimaryError(ms.currentPrimaryAddr())
}

func (ms *MasterServer) ensurePrimary() error {
	// One lease read before the decision. Held() is in-memory and can still
	// say true after the lease document has moved to another node.
	if ms.lease != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := ms.lease.RefreshView(ctx)
		cancel()
		if err != nil {
			log.Printf("⚠️ refresh lease view: %v", err)
		}
	}
	if !ms.IsPrimary() {
		return ms.notPrimaryErr()
	}
	if ms.lease != nil && !ms.lease.Held() {
		ms.stepDown("lease lost")
		return ms.notPrimaryErr()
	}
	return nil
}

func (ms *MasterServer) stepDown(reason string) {
	if !ms.IsPrimary() {
		return
	}
	log.Printf("⬇️ stepping down from primary: %s", reason)
	ms.setRole(RoleStandby)
	// Sync lease view so in-memory held/epoch clear when we no longer own the lease.
	if ms.lease != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := ms.lease.RefreshView(ctx)
		cancel()
		if err != nil {
			log.Printf("⚠️ refresh lease view after step-down: %v", err)
		}
	}
}
