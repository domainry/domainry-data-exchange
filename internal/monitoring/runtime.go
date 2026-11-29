package monitoring

import (
	"sync/atomic"

	"github.com/domainry/domainry-data-exchange/internal/monitoringmodel"
)

// RuntimeState is process-local worker lifecycle evidence. Durable job and
// artifact facts remain in the source-owned persistence adapter.
type RuntimeState struct {
	workerRunning atomic.Bool
}

func NewRuntimeState() *RuntimeState { return &RuntimeState{} }

func (state *RuntimeState) SetWorkerRunning(running bool) {
	if state != nil {
		state.workerRunning.Store(running)
	}
}

func (state *RuntimeState) Snapshot() monitoringmodel.RuntimeSnapshot {
	if state == nil {
		return monitoringmodel.RuntimeSnapshot{}
	}
	return monitoringmodel.RuntimeSnapshot{WorkerRunning: state.workerRunning.Load(), WorkerSlots: 1}
}
