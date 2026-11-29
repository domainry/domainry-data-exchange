package dataexchangeapplication

import (
	"encoding/json"
	"testing"
	"time"

	dataexchange "github.com/domainry/domainry-data-exchange-sdk"
	dataexchangemodel "github.com/domainry/domainry-data-exchange/internal/domain/dataexchange/model"
	"github.com/domainry/domainry-data-exchange/internal/monitoringmodel"
	"github.com/domainry/domainry-foundation/requestcontext"
	"github.com/domainry/domainry-foundation/telemetry"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestDataExchangeJobTraceContinuesDurableProducerWithSafeSelectors(t *testing.T) {
	recorder := dataExchangeTraceRecorder(t)
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	producer := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled}))
	producer = requestcontext.WithOwnerExecutionID(producer, "dexjob-42")
	traceContext, err := json.Marshal(telemetry.CaptureAsyncLink(producer))
	if err != nil {
		t.Fatal(err)
	}
	item := dataexchangemodel.WorkItem{
		Job: dataexchange.Job{
			JobID: "dexjob-42", Operation: "export", UpdatedAt: time.Now().UTC().Add(-250 * time.Millisecond),
			Checkpoint: 2, Total: 4,
		},
		Payload: []byte(`{"customer":"acme"}`), TraceContext: traceContext, Attempts: 1,
	}
	_, span := startDataExchangeRunTrace(t.Context(), item)
	finishDataExchangeRunTrace(span, item, nil)

	ended := recorder.Ended()
	if len(ended) != 1 {
		t.Fatalf("ended spans=%d", len(ended))
	}
	observed := ended[0]
	if observed.Name() != dataExchangeRunOperation || observed.Parent().TraceID() != traceID || observed.Parent().SpanID() != spanID || observed.SpanKind() != trace.SpanKindConsumer {
		t.Fatalf("span name=%q parent=%v kind=%v", observed.Name(), observed.Parent(), observed.SpanKind())
	}
	attributes := map[string]any{}
	for _, item := range observed.Attributes() {
		attributes[string(item.Key)] = item.Value.AsInterface()
	}
	want := map[string]any{
		"domainry.owner": "data_exchange", "domainry.module": "data_exchange", "domainry.operation.key": dataExchangeRunOperation,
		"domainry.operation.kind": "execute", "domainry.span.kind": "data_exchange", "domainry.execution_id": "dexjob-42",
		"domainry.content.reference": monitoringmodel.ContentReference("job", "dexjob-42"), "domainry.job.operation": "export",
		"domainry.attempt": int64(2), "domainry.outcome": "completed", "domainry.checkpoint": int64(2), "domainry.total": int64(4),
	}
	for key, value := range want {
		if attributes[key] != value {
			t.Fatalf("attribute %s=%v want=%v; all=%v", key, attributes[key], value, attributes)
		}
	}
	if wait, ok := attributes["domainry.queue.wait_ms"].(float64); !ok || wait < 0 {
		t.Fatalf("queue wait=%v", attributes["domainry.queue.wait_ms"])
	}
	if string(item.Payload) != `{"customer":"acme"}` || len(item.TraceContext) == 0 {
		t.Fatalf("application payload and trace context were not kept in separate fields: %+v", item)
	}
}

func TestDataExchangeSubmitTraceIsProducer(t *testing.T) {
	recorder := dataExchangeTraceRecorder(t)
	_, span := startDataExchangeSubmitTrace(t.Context(), "import")
	finishDataExchangeSubmitTrace(span, dataexchange.Job{JobID: "dexjob-1"}, false, nil)
	ended := recorder.Ended()
	if len(ended) != 1 || ended[0].SpanKind() != trace.SpanKindProducer || ended[0].Name() != dataExchangeSubmitOperation {
		t.Fatalf("producer spans=%+v", ended)
	}
}

func dataExchangeTraceRecorder(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	previous := otel.GetTracerProvider()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		_ = provider.Shutdown(t.Context())
		otel.SetTracerProvider(previous)
	})
	return recorder
}
