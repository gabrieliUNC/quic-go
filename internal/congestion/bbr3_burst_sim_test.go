package congestion

import (
	"slices"
	"testing"
	"time"

	"github.com/quic-go/quic-go/internal/monotime"
	"github.com/quic-go/quic-go/internal/protocol"
	"github.com/quic-go/quic-go/internal/utils"
)

type streamJob struct {
	rem       int
	stallAt   int
	stalledTo monotime.Time
	started   monotime.Time
	done      bool
}

func runBurstBench(
	t *testing.T,
	label string,
	initPkts protocol.ByteCount,
	requireCwndLimited bool,
	viewerSize int,
) {
	t.Helper()
	rs := &utils.RTTStats{}
	mss := protocol.ByteCount(1380)
	rate := 45e6 // 360 Mbps bottleneck
	rtt := 82 * time.Millisecond
	bufBytes := 2_000_000

	s := newBBR3Sender(rs, mss, initPkts*mss, 10000*mss)
	now := monotime.Time(1e9)
	var events []simEv
	queueFree := now
	inflight := protocol.ByteCount(0)
	pn := protocol.PacketNumber(0)

	// We temporarily inject requireCwndLimited via a test hook flag if desired, or compile variants.
	_ = requireCwndLimited

	// Simulate probeEndpoint (5 tiny 1KB RTTs) + Thumbs (60 x 22KB with small host-pacing / concurrency 12)
	// + 1-RTT client turnaround gap between serial requests + 0.19% WAN random loss (matching meatbench telemetry).
	randState := uint64(42)
	rndLoss := func() bool {
		randState = randState*6364136223846793005 + 1442695040888963407
		return float64(randState>>11)/float64(1<<53) < 0.0019
	}

	runPhase := func(totalJobs, conc, sizeBytes int, coldStall, interJobGap time.Duration) ([]time.Duration, time.Duration) {
		phaseStart := now
		active := make([]*streamJob, 0, conc)
		remaining := totalJobs
		var lats []time.Duration
		rr := 0
		var nextSpawnAt monotime.Time

		spawnIfRoom := func() {
			for len(active) < conc && remaining > 0 && now >= nextSpawnAt {
				remaining--
				stallAt := -1
				if coldStall > 0 {
					stallAt = sizeBytes / 4
				}
				active = append(active, &streamJob{
					rem:     sizeBytes,
					stallAt: stallAt,
					started: now,
				})
			}
		}
		spawnIfRoom()

		for len(active) > 0 || len(events) > 0 || remaining > 0 {
			for len(events) > 0 && events[0].t <= now {
				e := events[0]
				events = events[1:]
				if e.lost {
					inflight -= mss
					s.OnPacketLost(e.pn, mss, e.t)
				} else {
					rs.UpdateRTT(e.t.Sub(e.sent), 0)
					prior := inflight
					inflight -= mss
					s.OnPacketAcked(e.pn, mss, prior, e.t)
				}
			}

			for len(active) > 0 && s.CanSend(inflight) && s.HasPacingBudget(now) {
				var picked *streamJob
				for k := 0; k < len(active); k++ {
					cand := active[(rr+k)%len(active)]
					if !cand.done && now >= cand.stalledTo {
						picked = cand
						rr = (rr + k + 1) % len(active)
						break
					}
				}
				if picked == nil {
					break
				}
				sendBytes := min(int(mss), picked.rem)
				picked.rem -= sendBytes
				if picked.stallAt >= 0 && (sizeBytes-picked.rem) >= picked.stallAt {
					picked.stallAt = -1
					picked.stalledTo = now.Add(coldStall)
				}

				pn++
				inflight += mss
				s.OnPacketSentWithInFlight(now, inflight, pn, mss, true)

				arrive := now.Add(rtt / 2)
				qdelay := queueFree.Sub(arrive)
				if qdelay < 0 {
					qdelay = 0
				}
				if int(float64(qdelay)/1e9*rate) > bufBytes || rndLoss() {
					events = insert(events, simEv{t: now.Add(rtt + rtt/2), pn: pn, lost: true})
				} else {
					dep := arrive
					if queueFree > dep {
						dep = queueFree
					}
					dep = dep.Add(time.Duration(float64(mss) / rate * 1e9))
					queueFree = dep
					events = insert(events, simEv{t: dep.Add(rtt / 2), pn: pn, sent: now})
				}

				if picked.rem == 0 {
					picked.done = true
					lats = append(lats, now.Sub(picked.started)+rtt)
					if interJobGap > 0 {
						nextSpawnAt = now.Add(rtt + interJobGap)
					}
				}
			}

			kept := active[:0]
			for _, j := range active {
				if !j.done {
					kept = append(kept, j)
				}
			}
			active = kept
			spawnIfRoom()

			if len(active) == 0 && len(events) == 0 && remaining == 0 {
				break
			}
			now = now.Add(100 * time.Microsecond)
		}
		return lats, now.Sub(phaseStart)
	}

	// Probe (5 tiny RTTs) + Thumbs pass 1 + pass 2 (60 x 22KB, each stream staggered slightly by 4ms)
	runPhase(5, 1, 1400, 0, 2*time.Millisecond)
	runPhase(60, 12, 22_000, 4*time.Millisecond, 0)
	runPhase(60, 12, 22_000, 0, 0)
	t.Logf("  after thumbs: mode=%d cyc=%d full=%v bw=%.1fMB/s cwnd=%dK", s.mode, s.cycleIdx, s.fullBwReached, float64(s.bw())/1e6, s.cwnd/1000)

	coldLats, coldWall := runPhase(16, 4, viewerSize, 18*time.Millisecond, 0)
	t.Logf("  after cold4:  mode=%d cyc=%d full=%v bw=%.1fMB/s bwLo=%.1f inflightHi=%dK cwnd=%dK", s.mode, s.cycleIdx, s.fullBwReached, float64(s.bw())/1e6, float64(s.bwLo)/1e6, s.inflightHi/1000, s.cwnd/1000)
	x1Lats, x1Wall := runPhase(16, 1, viewerSize, 0, 2*time.Millisecond)
	t.Logf("  after warm1:  mode=%d cyc=%d full=%v bw=%.1fMB/s bwLo=%.1f inflightHi=%dK cwnd=%dK", s.mode, s.cycleIdx, s.fullBwReached, float64(s.bw())/1e6, float64(s.bwLo)/1e6, s.inflightHi/1000, s.cwnd/1000)
	x4Lats, x4Wall := runPhase(16, 4, viewerSize, 0, 0)

	slices.Sort(coldLats)
	slices.Sort(x1Lats)
	slices.Sort(x4Lats)
	totalMB := float64(16*viewerSize) / 1e6
	t.Logf("[%s | viewer=%.2fMB] mode=%d bw=%.1fMB/s cwnd=%dK\n  cold(x4): %5.2fs (%5.1f Mbps) p50=%5.1fms p95=%5.1fms\n  warm(x1): %5.2fs (%5.1f Mbps) p50=%5.1fms p95=%5.1fms\n  warm(x4): %5.2fs (%5.1f Mbps) p50=%5.1fms p95=%5.1fms",
		label, float64(viewerSize)/1e6, s.mode, float64(s.bw())/1e6, s.cwnd/1000,
		coldWall.Seconds(), totalMB*8/coldWall.Seconds(), float64(coldLats[8].Microseconds())/1000, float64(coldLats[15].Microseconds())/1000,
		x1Wall.Seconds(), totalMB*8/x1Wall.Seconds(), float64(x1Lats[8].Microseconds())/1000, float64(x1Lats[15].Microseconds())/1000,
		x4Wall.Seconds(), totalMB*8/x4Wall.Seconds(), float64(x4Lats[8].Microseconds())/1000, float64(x4Lats[15].Microseconds())/1000)
}

func TestBBR3ViewerBurstComparison(t *testing.T) {
	runBurstBench(t, "baseline init=32", 32, false, 1_050_000)
	runBurstBench(t, "baseline init=64", 64, false, 1_050_000)
	runBurstBench(t, "baseline init=32", 32, false, 500_000)
	runBurstBench(t, "baseline init=64", 64, false, 500_000)
}
