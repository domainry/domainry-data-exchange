package monitoringmodel

import "time"

const ObservationWindow = 5 * time.Minute

type PersistenceSnapshot struct {
	ObservedAt       time.Time
	Queued           int64
	Retrying         int64
	Live             int64
	LocalWorkerLive  int64
	InlineLive       int64
	Expired          int64
	DeadLetters      int64
	OldestRecoveryAt time.Time
	Arrivals         int64
	Completions      int64
	TerminalTotal    int64
	TerminalGood     int64
	TerminalBad      int64
	ArtifactBytes    int64
}

type RuntimeSnapshot struct {
	WorkerRunning bool
	WorkerSlots   int64
}
