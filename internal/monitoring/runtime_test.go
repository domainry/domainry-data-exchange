package monitoring

import "testing"

func TestRuntimeStateTracksTheSingleBackgroundWorker(t *testing.T) {
	state := NewRuntimeState()
	if snapshot := state.Snapshot(); snapshot.WorkerRunning || snapshot.WorkerSlots != 1 {
		t.Fatalf("initial snapshot=%+v", snapshot)
	}
	state.SetWorkerRunning(true)
	if snapshot := state.Snapshot(); !snapshot.WorkerRunning || snapshot.WorkerSlots != 1 {
		t.Fatalf("running snapshot=%+v", snapshot)
	}
	state.SetWorkerRunning(false)
	if state.Snapshot().WorkerRunning {
		t.Fatal("stopped worker remained running")
	}
}
