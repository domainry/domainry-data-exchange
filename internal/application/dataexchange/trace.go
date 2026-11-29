package dataexchangeapplication

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	dataexchange "github.com/domainry/domainry-data-exchange-sdk"
	dataexchangemodel "github.com/domainry/domainry-data-exchange/internal/domain/dataexchange/model"
	"github.com/domainry/domainry-data-exchange/internal/monitoringmodel"
	"github.com/domainry/domainry-foundation/requestcontext"
	"github.com/domainry/domainry-foundation/telemetry"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const (
	dataExchangeSubmitOperation = "data_exchange.job.submit"
	dataExchangeRunOperation    = "data_exchange.job.process"
)

func startDataExchangeSubmitTrace(ctx context.Context, operation string) (context.Context, trace.Span) {
	return otel.Tracer("github.com/domainry/domainry-data-exchange/job").Start(ctx, dataExchangeSubmitOperation,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("domainry.owner", "data_exchange"),
			attribute.String("domainry.module", "data_exchange"),
			attribute.String("domainry.operation.key", dataExchangeSubmitOperation),
			attribute.String("domainry.operation.kind", "enqueue"),
			attribute.String("domainry.span.kind", "data_exchange"),
			attribute.String("domainry.job.operation", strings.TrimSpace(operation)),
		),
	)
}

func finishDataExchangeSubmitTrace(span trace.Span, job dataexchange.Job, replayed bool, err error) {
	if span == nil {
		return
	}
	outcome := "queued"
	if replayed {
		outcome = "replayed"
	}
	if err != nil {
		code := dataExchangeErrorCode(err)
		outcome = "error"
		span.SetStatus(codes.Error, code)
		span.SetAttributes(attribute.String("domainry.error.code", code), attribute.String("domainry.error.kind", "data_exchange_submit"))
	}
	attributes := []attribute.KeyValue{attribute.String("domainry.outcome", outcome)}
	if job.JobID != "" {
		attributes = append(attributes,
			attribute.String("domainry.execution_id", job.JobID),
			attribute.String("domainry.content.reference", monitoringmodel.ContentReference("job", job.JobID)),
		)
	}
	span.SetAttributes(attributes...)
	span.End()
}

func startDataExchangeRunTrace(ctx context.Context, item dataexchangemodel.WorkItem) (context.Context, trace.Span) {
	link := dataExchangeAsyncLink(item.TraceContext)
	if link.OwnerExecutionID == "" {
		link.OwnerExecutionID = item.Job.JobID
	}
	ctx = requestcontext.WithOwnerExecutionID(ctx, item.Job.JobID)
	wait := time.Since(item.Job.UpdatedAt)
	if wait < 0 {
		wait = 0
	}
	attributes := []attribute.KeyValue{
		attribute.String("domainry.owner", "data_exchange"),
		attribute.String("domainry.module", "data_exchange"),
		attribute.String("domainry.operation.key", dataExchangeRunOperation),
		attribute.String("domainry.operation.kind", "execute"),
		attribute.String("domainry.span.kind", "data_exchange"),
		attribute.String("domainry.execution_id", item.Job.JobID),
		attribute.String("domainry.content.reference", monitoringmodel.ContentReference("job", item.Job.JobID)),
		attribute.String("domainry.job.operation", item.Job.Operation),
		attribute.Int("domainry.attempt", item.Attempts+1),
		attribute.Float64("domainry.queue.wait_ms", float64(wait)/float64(time.Millisecond)),
	}
	return telemetry.StartAsyncSpan(ctx, "github.com/domainry/domainry-data-exchange/job", dataExchangeRunOperation, link,
		trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attributes...))
}

func finishDataExchangeRunTrace(span trace.Span, item dataexchangemodel.WorkItem, err error) {
	if span == nil {
		return
	}
	outcome := "completed"
	if err != nil {
		code := dataExchangeErrorCode(err)
		outcome = "error"
		span.SetStatus(codes.Error, code)
		span.SetAttributes(attribute.String("domainry.error.code", code), attribute.String("domainry.error.kind", "data_exchange_processing"))
	}
	span.SetAttributes(
		attribute.String("domainry.outcome", outcome),
		attribute.Int("domainry.checkpoint", item.Job.Checkpoint),
		attribute.Int("domainry.total", item.Job.Total),
	)
	span.End()
}

func dataExchangeAsyncLink(raw []byte) telemetry.AsyncLink {
	var payload map[string]any
	if len(raw) == 0 || json.Unmarshal(raw, &payload) != nil {
		return telemetry.AsyncLink{}
	}
	return telemetry.ParseAsyncLink(payload)
}

func dataExchangeErrorCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.DeadlineExceeded):
		return "processing_timeout"
	case errors.Is(err, context.Canceled):
		return "processing_cancelled"
	case errors.Is(err, dataexchange.ErrSourceTooLarge):
		return "source_too_large"
	case errors.Is(err, dataexchange.ErrContentCorrupt):
		return "content_corrupt"
	case strings.Contains(strings.ToLower(err.Error()), "fencing token") || strings.Contains(strings.ToLower(err.Error()), "no longer running"):
		return "lease_lost"
	default:
		return "processing_failed"
	}
}
