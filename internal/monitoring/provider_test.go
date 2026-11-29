package monitoring

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/domainry/domainry-data-exchange/internal/monitoringmodel"
	monitoringcontract "github.com/domainry/domainry-monitoring-sdk/contract"
)

type persistenceStub struct {
	snapshot monitoringmodel.PersistenceSnapshot
}

func (stub persistenceStub) DataExchangeMonitoringSnapshot(context.Context, time.Time) (monitoringmodel.PersistenceSnapshot, error) {
	return stub.snapshot, nil
}

type traceDetailPersistenceStub struct {
	persistenceStub
	request   monitoringcontract.TraceDetailRequest
	principal monitoringcontract.TraceDetailPrincipal
}

func (stub *traceDetailPersistenceStub) DataExchangeTraceDetail(_ context.Context, request monitoringcontract.TraceDetailRequest, principal monitoringcontract.TraceDetailPrincipal) (monitoringcontract.TraceDetail, error) {
	stub.request, stub.principal = request, principal
	content := json.RawMessage(`{"status":"completed"}`)
	digest := sha256.Sum256(content)
	return monitoringcontract.TraceDetail{
		ContractVersion: monitoringcontract.TraceDetailContractVersion,
		Owner:           request.Owner, OwnerExecutionID: request.OwnerExecutionID, ContentReference: request.ContentReference,
		SpanKind: request.SpanKind, Title: "Data Exchange job", Redacted: true, RetrievedAt: time.Now().UTC(),
		Sections: []monitoringcontract.TraceDetailSection{{
			Key: "state", Label: "State", MediaType: monitoringcontract.TraceDetailMediaTypeJSON, Content: content,
			PayloadSHA256: hex.EncodeToString(digest[:]), OriginalBytes: int64(len(content)),
		}},
	}, nil
}

func TestProviderDeclaresExactDataExchangeInventoryAndHonestLimits(t *testing.T) {
	now := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
	provider, err := NewProvider(Sources{
		Persistence: persistenceStub{snapshot: monitoringmodel.PersistenceSnapshot{
			Queued: 3, Live: 2, LocalWorkerLive: 1, InlineLive: 1, Expired: 1, DeadLetters: 1,
			OldestRecoveryAt: now.Add(-4 * time.Minute), Arrivals: 8, Completions: 4,
			TerminalTotal: 4, TerminalGood: 3, TerminalBad: 1, ArtifactBytes: 4096,
		}},
		Runtime: func() monitoringmodel.RuntimeSnapshot {
			return monitoringmodel.RuntimeSnapshot{WorkerRunning: true, WorkerSlots: 1}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	provider.now = func() time.Time { return now }
	descriptor := provider.Descriptor()
	if !reflect.DeepEqual(descriptor.CapacityKeys, []string{capacityArtifactStorage, capacityExecutionConcurrency, capacityWorkerSlots}) || !reflect.DeepEqual(descriptor.QueueKeys, []string{queueJob}) || !reflect.DeepEqual(descriptor.SLOKeys, []string{sloJobCompletion}) || !reflect.DeepEqual(descriptor.ControlKeys, []string{controlPause, controlRedrive, controlResume}) || len(descriptor.DependencyKeys) != 0 {
		t.Fatalf("unexpected descriptor inventory: %+v", descriptor)
	}
	observation, err := provider.Observe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err = observation.Validate(); err != nil {
		t.Fatalf("invalid observation: %v\n%+v", err, observation)
	}
	artifact := capacity(observation, capacityArtifactStorage)
	if artifact.Current == nil || *artifact.Current != 4096 || artifact.ConfiguredLimit != nil {
		t.Fatalf("artifact capacity must expose exact usage without inventing a limit: %+v", artifact)
	}
	executions := capacity(observation, capacityExecutionConcurrency)
	if executions.Current == nil || *executions.Current != 2 || executions.ConfiguredLimit != nil {
		t.Fatalf("execution concurrency must expose live leases without inventing an inline limit: %+v", executions)
	}
	workers := capacity(observation, capacityWorkerSlots)
	if workers.Current == nil || *workers.Current != 1 || workers.ConfiguredLimit == nil || *workers.ConfiguredLimit != 1 || workers.State != monitoringcontract.CapacityStateExhausted {
		t.Fatalf("worker capacity=%+v", workers)
	}
	queue := observation.Queues[0]
	if queue.Depth == nil || *queue.Depth != 5 || queue.State != monitoringcontract.QueueStateNotConverging {
		t.Fatalf("job queue=%+v", queue)
	}
	if observation.Status != monitoringcontract.OwnerStatusDegraded {
		t.Fatalf("status=%s", observation.Status)
	}
}

func TestProviderDoesNotReportKnownZeroWhenWorkerIsStopped(t *testing.T) {
	provider, err := NewProvider(Sources{Persistence: persistenceStub{}, Runtime: func() monitoringmodel.RuntimeSnapshot {
		return monitoringmodel.RuntimeSnapshot{WorkerSlots: 1}
	}})
	if err != nil {
		t.Fatal(err)
	}
	observation, err := provider.Observe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	workers := capacity(observation, capacityWorkerSlots)
	if workers.Meta.Availability != monitoringcontract.AvailabilityUnknown || workers.Meta.ErrorCode != "data_exchange_worker_not_running" || workers.Current != nil {
		t.Fatalf("stopped worker must be explicit unknown: %+v", workers)
	}
}

func TestProviderRoutesTraceDetailOnlyToDataExchangeSource(t *testing.T) {
	source := &traceDetailPersistenceStub{}
	provider, err := NewProvider(Sources{Persistence: source})
	if err != nil {
		t.Fatal(err)
	}
	attempt := 1
	request := monitoringcontract.TraceDetailRequest{
		ContractVersion: monitoringcontract.TraceDetailContractVersion, Owner: ownerDataExchange, OwnerExecutionID: "dexjob-1",
		ContentReference: "job:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		SpanKind:         "data_exchange", OperationKey: "data_exchange.job.process", Attempt: &attempt,
	}
	principal := monitoringcontract.TraceDetailPrincipal{WorkspaceID: "workspace-a", SubjectID: "operator", RequestID: "0123456789abcdef0123456789abcdef"}
	detail, err := provider.ResolveTraceDetail(t.Context(), request, principal)
	if err != nil || detail.OwnerExecutionID != request.OwnerExecutionID {
		t.Fatalf("detail=%+v err=%v", detail, err)
	}
	if source.request != request || source.principal != principal {
		t.Fatalf("source request=%+v principal=%+v", source.request, source.principal)
	}
	request.Owner = "scheduler"
	if _, err = provider.ResolveTraceDetail(t.Context(), request, principal); monitoringcontract.TraceDetailErrorCodeOf(err) != monitoringcontract.TraceDetailErrorInvalid {
		t.Fatalf("foreign owner err=%v", err)
	}
}

func capacity(observation monitoringcontract.OwnerObservation, key string) monitoringcontract.CapacityObservation {
	for _, item := range observation.Capacities {
		if item.Key == key {
			return item
		}
	}
	return monitoringcontract.CapacityObservation{}
}
