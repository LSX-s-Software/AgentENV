package scheduler

import (
	"time"

	schedulerv1 "agentenv/services/api/proto"
	"go.uber.org/zap"
)

// Disk state belongs to one runtime instance and one leader. Never infer
// recovery from an absent filesystem or from a later report's arrival time.
type diskPressure struct {
	sampledAt int64
	blocked   map[string]bool
}

type diskPolicy struct {
	high, low uint32
	logger    *zap.Logger
}

func (p diskPolicy) observe(state diskPressure, req *schedulerv1.HeartbeatRequest, now time.Time, ttl time.Duration) diskPressure {
	snap := req.GetSnapshot()
	at := snap.GetReportedAtUnixMs()
	if p.high == 0 || at <= state.sampledAt || at <= now.Add(-ttl).UnixMilli() || at > now.Add(ttl).UnixMilli() {
		return state
	}
	state.sampledAt = at
	for _, d := range snap.GetDisks() {
		if !d.GetBacksAgentenvData() || d.FilesystemId == "" || d.AvailableBytes == nil || d.TotalBytes == 0 || *d.AvailableBytes > d.TotalBytes {
			continue
		}
		used := d.TotalBytes - *d.AvailableBytes
		// Compare before rounding to whole percentages, without overflowing u64.
		percent := float64(used) * 100 / float64(d.TotalBytes)
		blocked := state.blocked[d.FilesystemId]
		switch {
		case !blocked && percent >= float64(p.high):
			if state.blocked == nil {
				state.blocked = make(map[string]bool)
			}
			state.blocked[d.FilesystemId] = true
		case blocked && percent <= float64(p.low):
			delete(state.blocked, d.FilesystemId)
		default:
			continue
		}
		p.logger.Info("node filesystem pressure changed",
			zap.String("node_id", req.GetNodeId()), zap.String("filesystem_id", d.FilesystemId),
			zap.String("mount", d.MountPoint), zap.Float64("used_percent", percent),
			zap.Uint32("max_percent", p.high), zap.Uint32("resume_percent", p.low),
			zap.Bool("disk_pressure", len(state.blocked) != 0))
	}
	return state
}
