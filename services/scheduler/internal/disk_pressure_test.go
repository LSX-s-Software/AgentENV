package scheduler

import (
	"context"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"
	"agentenv/services/shared/config"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func diskSample(id string, used uint64) *schedulerv1.DiskMetric {
	available := uint64(1000) - used
	return &schedulerv1.DiskMetric{FilesystemId: id, BacksAgentenvData: true, TotalBytes: 1000, AvailableBytes: &available}
}

func diskLimit() *config.NodeResourceLimit {
	return &config.NodeResourceLimit{MaxDiskUsedPercent: uint32Ptr(80), ResumeDiskUsedPercent: uint32Ptr(70)}
}

func TestDiskPressureNeedsFreshRecoveryPerFilesystem(t *testing.T) {
	now := time.Now()
	registry := NewAtomicNodeRegistry([]Node{{ID: "a"}}, time.Second)
	NewService(nil, registry, nil, nil, WithNodeResourceLimit(diskLimit()))
	instance := "one"
	report := func(offset int, want bool, disks ...*schedulerv1.DiskMetric) {
		t.Helper()
		at := now.Add(time.Duration(offset) * time.Millisecond)
		req := &schedulerv1.HeartbeatRequest{NodeId: "a", ServiceInstanceId: instance, Snapshot: &schedulerv1.NodeSnapshot{Disks: disks, ReportedAtUnixMs: at.UnixMilli()}}
		if _, _, err := registry.Heartbeat(req, now); err != nil {
			t.Fatal(err)
		}
		if registry.SchedulingSnapshot("a").DiskPressure != want {
			t.Fatalf("sample %d: want blocked=%v", offset, want)
		}
	}
	other := diskSample("other", 990)
	other.BacksAgentenvData = false
	report(-10, false, other, diskSample("a", 799))
	report(-9, true, diskSample("a", 800))
	report(-8, true, diskSample("a", 750), diskSample("b", 900))
	report(-7, true, diskSample("a", 700))
	report(-6, true)
	report(-5, true, diskSample("b", 701))
	report(-4, true, &schedulerv1.DiskMetric{FilesystemId: "b", BacksAgentenvData: true, TotalBytes: 1000})
	report(-6, true, diskSample("b", 0))
	now = now.Add(2 * time.Second)
	report(-1500, true, diskSample("b", 0))
	report(-3, false, diskSample("b", 700))
	report(-2, true, diskSample("b", 900))
	instance = "two"
	report(-1, false, diskSample("b", 750))
}

func TestDiskPressurePlacementAndFailover(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	registry := NewAtomicNodeRegistry(nil, 0)
	registry.SetWithLabels([]Node{{ID: "a"}, {ID: "b"}}, nil, map[string]map[string]string{"a": {"pool": "gpu"}})
	svc := NewService(nil, registry, NewStrategy("round_robin"), NewInMemoryBindingStore(defaultBindingTTL),
		WithAffinityLabelKeys([]string{"pool"}), WithNodeResourceLimit(diskLimit()))
	report := func(node string, used uint64) {
		t.Helper()
		req := &schedulerv1.HeartbeatRequest{NodeId: node, ServiceInstanceId: "instance", Snapshot: &schedulerv1.NodeSnapshot{
			Status: statusReady, ReportedAtUnixMs: now.UnixMilli(), Disks: []*schedulerv1.DiskMetric{diskSample("root", used)},
		}}
		if node == "a" {
			req.SandboxIds = []string{"existing"}
		}
		if _, err := svc.Heartbeat(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	report("a", 800)
	report("b", 750)
	hint := affinityScheduleRequest(map[string]string{"pool": "gpu"}, false)
	if resp, err := svc.Schedule(ctx, hint); err != nil || resp.Node.NodeId != "b" {
		t.Fatalf("fallback: %v %v", resp, err)
	}
	now = now.Add(time.Millisecond)
	report("b", 800)
	if _, err := svc.Schedule(ctx, hint); status.Code(err) != codes.Unavailable {
		t.Fatalf("expected unavailable: %v", err)
	}
	if _, err := svc.LookupNode(ctx, &schedulerv1.LookupNodeRequest{SandboxId: "existing"}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Schedule(ctx, &schedulerv1.ScheduleRequest{SandboxAgnostic: true}); err != nil {
		t.Fatal(err)
	}
	// A new leader rebuilds from the pulled sample without inheriting the old latch.
	fresh := NewAtomicNodeRegistry([]Node{{ID: "b"}}, 0)
	leader := NewService(nil, fresh, NewStrategy("round_robin"), nil, WithNodeResourceLimit(diskLimit()))
	req := &schedulerv1.HeartbeatRequest{NodeId: "b", ServiceInstanceId: "instance", Snapshot: &schedulerv1.NodeSnapshot{
		ReportedAtUnixMs: now.UnixMilli(), Disks: []*schedulerv1.DiskMetric{diskSample("root", 750)},
	}}
	if _, err := leader.ingestNodeReport(req, now, now); err != nil || fresh.SchedulingSnapshot("b").DiskPressure {
		t.Fatalf("rebuild: %v", err)
	}
}
