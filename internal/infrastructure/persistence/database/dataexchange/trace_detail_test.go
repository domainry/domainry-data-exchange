package dataexchange

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"
	"time"

	dataexchange "github.com/domainry/domainry-data-exchange-sdk"
	dataexchangemodel "github.com/domainry/domainry-data-exchange/internal/domain/dataexchange/model"
	persistenceengine "github.com/domainry/domainry-data-exchange/internal/infrastructure/persistence"
	persistenceschema "github.com/domainry/domainry-data-exchange/internal/infrastructure/persistence/database/schema"
	"github.com/domainry/domainry-data-exchange/internal/monitoringmodel"
	"github.com/domainry/domainry-foundation/requestcontext"
	"github.com/domainry/domainry-foundation/telemetry"
	sharedworkerscope "github.com/domainry/domainry-foundation/workerscope"
	monitoringcontract "github.com/domainry/domainry-monitoring-sdk/contract"
	"go.opentelemetry.io/otel/trace"
	_ "modernc.org/sqlite"
)

func TestDataExchangeTraceDetailIsWorkspaceScopedRedactedAndKeepsOriginalProducer(t *testing.T) {
	store, database := openDataExchangeTraceStore(t)
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	producer := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled}))
	request := dataexchange.ExportRequest{
		Scope:    dataexchange.Scope{WorkspaceID: "workspace-a", ActorID: "owner-a", RoleKey: "operator"},
		Provider: "records", ObjectKey: "contact", IdempotencyKey: "trace-job",
		ReferenceID: "report-42", Options: []byte(`{"customer":"acme","password":"password-value","authorization":"Bearer secret-token"}`),
	}
	job, replayed, err := store.SubmitExport(producer, request)
	if err != nil || replayed {
		t.Fatalf("job=%+v replayed=%v err=%v", job, replayed, err)
	}
	var durableContext string
	if err = database.QueryRow(`SELECT trace_context FROM _data_exchange_jobs WHERE workspace_id=? AND job_id=?`, request.Scope.WorkspaceID, job.JobID).Scan(&durableContext); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(durableContext, traceID.String()) || !strings.Contains(durableContext, job.JobID) {
		t.Fatalf("durable async trace identity missing: %s", durableContext)
	}

	first, claimed, err := store.ClaimJob(t.Context(), dataexchange.JobRequest{Scope: request.Scope, JobID: job.JobID, Provider: request.Provider, Operation: "export"}, "worker-1", time.Minute)
	if err != nil || !claimed {
		t.Fatalf("first claim=%v item=%+v err=%v", claimed, first, err)
	}
	if string(first.Payload) != string(request.Options) || strings.Contains(string(first.Payload), telemetry.AsyncPayloadKey) || !strings.Contains(string(first.TraceContext), traceID.String()) {
		t.Fatalf("provider payload and framework trace context crossed boundaries: payload=%s trace=%s", first.Payload, first.TraceContext)
	}
	if err = store.Fail(t.Context(), first, dataexchangemodel.FailurePlan{Status: "queued", Code: "processing_failed", Attempts: 1, NextAttemptAt: time.Now().UTC().Add(-time.Second)}); err != nil {
		t.Fatal(err)
	}
	secondTraceID, _ := trace.TraceIDFromHex("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	secondSpanID, _ := trace.SpanIDFromHex("bbbbbbbbbbbbbbbb")
	secondProducer := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: secondTraceID, SpanID: secondSpanID, TraceFlags: trace.FlagsSampled}))
	second, claimed, err := store.ClaimJob(secondProducer, dataexchange.JobRequest{Scope: request.Scope, JobID: job.JobID, Provider: request.Provider, Operation: "export"}, "worker-2", time.Minute)
	if err != nil || !claimed || second.Attempts != 1 {
		t.Fatalf("second claim=%v item=%+v err=%v", claimed, second, err)
	}
	if err = database.QueryRow(`SELECT trace_context FROM _data_exchange_jobs WHERE workspace_id=? AND job_id=?`, request.Scope.WorkspaceID, job.JobID).Scan(&durableContext); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(durableContext, traceID.String()) || strings.Contains(durableContext, secondTraceID.String()) {
		t.Fatalf("retry replaced original async trace identity: %s", durableContext)
	}

	attempt := 2
	selector := monitoringcontract.TraceDetailRequest{
		ContractVersion: monitoringcontract.TraceDetailContractVersion,
		Owner:           "data_exchange", OwnerExecutionID: job.JobID,
		ContentReference: monitoringmodel.ContentReference("job", job.JobID),
		SpanKind:         "data_exchange", OperationKey: "data_exchange.job.process", Attempt: &attempt,
	}
	principal := monitoringcontract.TraceDetailPrincipal{WorkspaceID: "workspace-a", SubjectID: "operator", RequestID: strings.Repeat("a", 32)}
	detail, err := store.DataExchangeTraceDetail(t.Context(), selector, principal)
	if err != nil {
		t.Fatal(err)
	}
	if err = detail.ValidateFor(selector); err != nil {
		t.Fatalf("invalid detail: %v\n%+v", err, detail)
	}
	encoded, _ := json.Marshal(detail)
	text := string(encoded)
	for _, forbidden := range []string{"password-value", "secret-token", traceID.String(), spanID.String(), telemetry.AsyncPayloadKey, "worker-1", "worker-2"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("sensitive/internal value %q escaped into detail: %s", forbidden, text)
		}
	}
	if !strings.Contains(text, "acme") || !strings.Contains(text, "report-42") || !strings.Contains(text, "processing_failed") {
		t.Fatalf("authorized durable evidence missing: %s", text)
	}

	foreign := principal
	foreign.WorkspaceID = "workspace-b"
	if _, err = store.DataExchangeTraceDetail(t.Context(), selector, foreign); monitoringcontract.TraceDetailErrorCodeOf(err) != monitoringcontract.TraceDetailErrorNotFound {
		t.Fatalf("cross-workspace lookup err=%v", err)
	}
	selector.ContentReference = monitoringmodel.ContentReference("job", "invented")
	if _, err = store.DataExchangeTraceDetail(t.Context(), selector, principal); monitoringcontract.TraceDetailErrorCodeOf(err) != monitoringcontract.TraceDetailErrorNotFound {
		t.Fatalf("invented reference err=%v", err)
	}
}

func TestDataExchangeTraceDetailSectionIsBounded(t *testing.T) {
	section, err := dataExchangeTraceDetailSection("request", "Request", map[string]any{"payload": strings.Repeat("x", monitoringcontract.TraceDetailMaxSectionBytes+1)})
	if err != nil {
		t.Fatal(err)
	}
	if !section.Truncated || section.OriginalBytes <= int64(len(section.Content)) {
		t.Fatalf("section was not bounded: %+v", section)
	}
	if err = section.Validate(); err != nil {
		t.Fatal(err)
	}
}

func openDataExchangeTraceStore(t *testing.T) (*Store, *sql.DB) {
	t.Helper()
	database, err := sql.Open("sqlite", "file:"+t.Name()+"?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	database.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = database.Close() })
	engine, err := persistenceengine.NewEngine("sqlite")
	if err != nil {
		t.Fatal(err)
	}
	migrations, err := persistenceschema.SchemaMigrations(engine, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, migration := range migrations {
		if _, err = database.Exec(migration.SQL); err != nil {
			t.Fatal(err)
		}
	}
	renderer := engine.Dialect().WithSchema("")
	workerMigrations, err := sharedworkerscope.SchemaMigrationsForDialect(renderer)
	if err != nil {
		t.Fatal(err)
	}
	for _, migration := range workerMigrations {
		for _, statement := range migration.Statements {
			if _, err = database.Exec(statement); err != nil {
				t.Fatal(err)
			}
		}
	}
	store := &Store{
		db: database, engine: engine, renderer: renderer, workerScopes: sharedworkerscope.NewStore(database, renderer),
		workspaceContext: func(ctx context.Context, workspace, actor string) context.Context {
			return requestcontext.WithActorID(requestcontext.WithWorkspaceID(ctx, workspace), actor)
		},
		monitoringWorkerOwner: "runtime:app",
	}
	return store, database
}
