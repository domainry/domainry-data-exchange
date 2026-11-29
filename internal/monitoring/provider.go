package monitoring

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/domainry/domainry-data-exchange/internal/monitoringmodel"
	monitoringcontract "github.com/domainry/domainry-monitoring-sdk/contract"
	monitoringmodulehost "github.com/domainry/domainry-monitoring-sdk/modulehost"
)

const (
	ownerDataExchange                  = "data_exchange"
	capacityArtifactStorage            = "data_exchange.artifact_storage"
	capacityExecutionConcurrency       = "data_exchange.execution_concurrency"
	capacityWorkerSlots                = "data_exchange.worker_slots"
	queueJob                           = "data_exchange.job"
	sloJobCompletion                   = "data_exchange.job_completion"
	controlPause                       = "data_exchange.pause"
	controlRedrive                     = "data_exchange.redrive"
	controlResume                      = "data_exchange.resume"
	freshnessSeconds             int64 = 30
)

type PersistenceSource interface {
	DataExchangeMonitoringSnapshot(context.Context, time.Time) (monitoringmodel.PersistenceSnapshot, error)
}

type TraceDetailSource interface {
	DataExchangeTraceDetail(context.Context, monitoringcontract.TraceDetailRequest, monitoringcontract.TraceDetailPrincipal) (monitoringcontract.TraceDetail, error)
}

type Sources struct {
	Persistence PersistenceSource
	Runtime     func() monitoringmodel.RuntimeSnapshot
}

type Provider struct {
	sources    Sources
	descriptor monitoringcontract.OwnerDescriptor
	now        func() time.Time
}

func NewProvider(sources Sources) (*Provider, error) {
	if sources.Persistence == nil {
		return nil, fmt.Errorf("Data Exchange monitoring persistence source is required")
	}
	descriptor := monitoringcontract.SealOwnerDescriptor(monitoringcontract.OwnerDescriptor{
		Owner: ownerDataExchange, Module: ownerDataExchange, Service: "domainry-data-exchange", Topology: "module", FreshnessSeconds: freshnessSeconds,
		CapacityKeys: []string{capacityArtifactStorage, capacityExecutionConcurrency, capacityWorkerSlots}, QueueKeys: []string{queueJob},
		SLOKeys: []string{sloJobCompletion}, ControlKeys: []string{controlPause, controlRedrive, controlResume},
	})
	return &Provider{sources: sources, descriptor: descriptor, now: func() time.Time { return time.Now().UTC() }}, nil
}

func (provider *Provider) Descriptor() monitoringcontract.OwnerDescriptor { return provider.descriptor }

func (provider *Provider) ResolveTraceDetail(ctx context.Context, request monitoringcontract.TraceDetailRequest, principal monitoringcontract.TraceDetailPrincipal) (monitoringcontract.TraceDetail, error) {
	if err := request.Validate(); err != nil || request.Owner != ownerDataExchange {
		return monitoringcontract.TraceDetail{}, monitoringcontract.NewTraceDetailError(monitoringcontract.TraceDetailErrorInvalid, err)
	}
	if err := principal.Validate(); err != nil {
		return monitoringcontract.TraceDetail{}, monitoringcontract.NewTraceDetailError(monitoringcontract.TraceDetailErrorDenied, err)
	}
	source, ok := provider.sources.Persistence.(TraceDetailSource)
	if !ok || source == nil {
		return monitoringcontract.TraceDetail{}, monitoringcontract.NewTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, nil)
	}
	detail, err := source.DataExchangeTraceDetail(ctx, request, principal)
	if err != nil {
		return monitoringcontract.TraceDetail{}, err
	}
	if err := detail.ValidateFor(request); err != nil {
		return monitoringcontract.TraceDetail{}, monitoringcontract.NewTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, err)
	}
	return detail, nil
}

func (provider *Provider) Observe(ctx context.Context) (monitoringcontract.OwnerObservation, error) {
	observedAt := provider.now().UTC()
	persistence, err := provider.sources.Persistence.DataExchangeMonitoringSnapshot(ctx, observedAt)
	if err != nil {
		return monitoringcontract.OwnerObservation{}, err
	}
	runtime := monitoringmodel.RuntimeSnapshot{}
	if provider.sources.Runtime != nil {
		runtime = provider.sources.Runtime()
	}
	observation := monitoringcontract.OwnerObservation{
		Descriptor: provider.descriptor, ObservedAt: observedAt,
		Capacities: []monitoringcontract.CapacityObservation{
			unboundedCapacity(capacityArtifactStorage, "storage", "data_exchange_durable_content", "bytes", "data_exchange.artifact_storage", observedAt, float64(persistence.ArtifactBytes)),
			unboundedCapacity(capacityExecutionConcurrency, "concurrency", "data_exchange_live_leases", "executions", "data_exchange.execution_concurrency", observedAt, float64(persistence.Live)),
			workerCapacity(persistence, runtime, observedAt),
		},
		Queues:    []monitoringcontract.QueueObservation{jobQueue(persistence, observedAt)},
		SLOInputs: []monitoringcontract.SLOInput{jobCompletionSLO(persistence, observedAt)},
		Controls: []monitoringcontract.ControlDescriptor{
			{Key: controlPause, Label: "Pause Data Exchange processing", Effect: "write", Risk: "medium", Permission: "data_exchange.operations.pause"},
			{Key: controlRedrive, Label: "Redrive Data Exchange dead letters", Effect: "write", Risk: "high", Permission: "data_exchange.operations.redrive"},
			{Key: controlResume, Label: "Resume Data Exchange processing", Effect: "write", Risk: "medium", Permission: "data_exchange.operations.resume"},
		},
	}
	observation.Status = dataExchangeStatus(observation)
	return observation.Normalize(), nil
}

func workerCapacity(snapshot monitoringmodel.PersistenceSnapshot, runtime monitoringmodel.RuntimeSnapshot, observedAt time.Time) monitoringcontract.CapacityObservation {
	if runtime.WorkerSlots <= 0 {
		return monitoringcontract.CapacityObservation{Key: capacityWorkerSlots, Owner: ownerDataExchange, ResourceKind: "concurrency", Meta: monitoringcontract.NotConfiguredMeta("data_exchange_worker", "workers"), State: monitoringcontract.CapacityStateUnknown, ThresholdProfile: "data_exchange.worker_slots"}
	}
	if !runtime.WorkerRunning {
		return monitoringcontract.CapacityObservation{Key: capacityWorkerSlots, Owner: ownerDataExchange, ResourceKind: "concurrency", Meta: monitoringcontract.UnknownMeta("data_exchange_worker", "workers", "data_exchange_worker_not_running"), State: monitoringcontract.CapacityStateUnknown, ThresholdProfile: "data_exchange.worker_slots"}
	}
	current, limit := float64(snapshot.LocalWorkerLive), float64(runtime.WorkerSlots)
	state := monitoringcontract.CapacityStateNormal
	if current >= limit {
		state = monitoringcontract.CapacityStateExhausted
	}
	return monitoringcontract.CapacityObservation{
		Key: capacityWorkerSlots, Owner: ownerDataExchange, ResourceKind: "concurrency", Meta: monitoringcontract.AvailableMeta(observedAt, "data_exchange_background_leases", "workers", 0),
		Current: monitoringcontract.Number(current), ConfiguredLimit: monitoringcontract.Number(limit), State: state, ThresholdProfile: "data_exchange.worker_slots",
	}
}

func unboundedCapacity(key, kind, source, unit, profile string, observedAt time.Time, current float64) monitoringcontract.CapacityObservation {
	return monitoringcontract.CapacityObservation{
		Key: key, Owner: ownerDataExchange, ResourceKind: kind, Meta: monitoringcontract.AvailableMeta(observedAt, source, unit, 0),
		Current: monitoringcontract.Number(current), State: monitoringcontract.CapacityStateNormal, ThresholdProfile: profile,
	}
}

func jobQueue(snapshot monitoringmodel.PersistenceSnapshot, observedAt time.Time) monitoringcontract.QueueObservation {
	depth := snapshot.Queued + snapshot.Expired + snapshot.DeadLetters
	windowSeconds := monitoringmodel.ObservationWindow.Seconds()
	arrivalRate := float64(snapshot.Arrivals) / windowSeconds
	completionRate := float64(snapshot.Completions) / windowSeconds
	state := monitoringcontract.QueueStateStable
	switch {
	case snapshot.Expired+snapshot.DeadLetters > 0:
		state = monitoringcontract.QueueStateNotConverging
	case depth > 0 && arrivalRate > completionRate:
		state = monitoringcontract.QueueStateGrowing
	case depth > 0 && completionRate > arrivalRate:
		state = monitoringcontract.QueueStateConverging
	}
	out := monitoringcontract.QueueObservation{
		Key: queueJob, Owner: ownerDataExchange, Meta: monitoringcontract.AvailableMeta(observedAt, "data_exchange_jobs", "jobs", int64(windowSeconds)),
		Depth: monitoringcontract.Number(float64(depth)), ArrivalRate: monitoringcontract.Number(arrivalRate), CompletionRate: monitoringcontract.Number(completionRate),
		CapacityKey: capacityWorkerSlots, State: state,
	}
	if !snapshot.OldestRecoveryAt.IsZero() {
		out.OldestAgeSeconds = monitoringcontract.Number(math.Max(observedAt.Sub(snapshot.OldestRecoveryAt).Seconds(), 0))
	}
	if depth > 0 && completionRate > arrivalRate {
		out.DrainETASeconds = monitoringcontract.Number(float64(depth) / (completionRate - arrivalRate))
	}
	return out
}

func jobCompletionSLO(snapshot monitoringmodel.PersistenceSnapshot, observedAt time.Time) monitoringcontract.SLOInput {
	return monitoringcontract.SLOInput{
		Key: sloJobCompletion, Owner: ownerDataExchange,
		Meta:      monitoringcontract.AvailableMeta(observedAt, "data_exchange_job_terminal_states", "jobs", int64(monitoringmodel.ObservationWindow.Seconds())),
		Objective: monitoringcontract.Number(.99), Total: monitoringcontract.Number(float64(snapshot.TerminalTotal)),
		Good: monitoringcontract.Number(float64(snapshot.TerminalGood)), Bad: monitoringcontract.Number(float64(snapshot.TerminalBad)),
	}
}

func dataExchangeStatus(observation monitoringcontract.OwnerObservation) monitoringcontract.OwnerStatus {
	status := monitoringcontract.OwnerStatusHealthy
	for _, capacity := range observation.Capacities {
		if capacity.Key == capacityWorkerSlots && (capacity.Meta.Availability == monitoringcontract.AvailabilityUnknown || capacity.State == monitoringcontract.CapacityStateExhausted) {
			status = monitoringcontract.OwnerStatusDegraded
		}
	}
	for _, queue := range observation.Queues {
		if queue.State == monitoringcontract.QueueStateGrowing || queue.State == monitoringcontract.QueueStateNotConverging {
			status = monitoringcontract.OwnerStatusDegraded
		}
	}
	for _, slo := range observation.SLOInputs {
		if slo.Total != nil && slo.Bad != nil && *slo.Total > 0 && *slo.Bad / *slo.Total > .01 {
			status = monitoringcontract.OwnerStatusDegraded
		}
	}
	return status
}

var _ monitoringmodulehost.Provider = (*Provider)(nil)
var _ monitoringmodulehost.TraceDetailResolver = (*Provider)(nil)
