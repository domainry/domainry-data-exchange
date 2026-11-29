package dataexchange

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/domainry/domainry-data-exchange/internal/monitoringmodel"
	"github.com/domainry/domainry-foundation/secrets"
	"github.com/domainry/domainry-foundation/telemetry"
	monitoringcontract "github.com/domainry/domainry-monitoring-sdk/contract"
	"github.com/domainry/domainry-orm/query"
)

const (
	dataExchangeTraceDetailOwner     = "data_exchange"
	dataExchangeTraceDetailSpanKind  = "data_exchange"
	dataExchangeTraceDetailOperation = "data_exchange.job.process"
)

type dataExchangeTraceJob struct {
	JobID, Provider, Operation, ObjectKey, ReferenceID string
	RequestPayload                                     []byte
	Status                                             string
	Checkpoint, Total, ResultChunks                    int
	SourceSHA256                                       string
	SourceBytes                                        int64
	SourceChunks                                       int
	ArtifactID, ErrorCode                              string
	Attempts                                           int
	CreatedAt, UpdatedAt                               time.Time
}

// DataExchangeTraceDetail resolves one safe Tempo selector against the
// authenticated workspace. Raw chunks, lease state, fencing tokens and the
// durable trace context never cross the Owner boundary.
func (s *Store) DataExchangeTraceDetail(ctx context.Context, request monitoringcontract.TraceDetailRequest, principal monitoringcontract.TraceDetailPrincipal) (monitoringcontract.TraceDetail, error) {
	if s == nil || s.db == nil {
		return monitoringcontract.TraceDetail{}, dataExchangeTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, nil)
	}
	if err := request.Validate(); err != nil || request.Owner != dataExchangeTraceDetailOwner || request.SpanKind != dataExchangeTraceDetailSpanKind || request.OperationKey != dataExchangeTraceDetailOperation || strings.TrimSpace(request.OwnerExecutionID) == "" || request.Attempt == nil {
		return monitoringcontract.TraceDetail{}, dataExchangeTraceDetailError(monitoringcontract.TraceDetailErrorInvalid, err)
	}
	if err := principal.Validate(); err != nil {
		return monitoringcontract.TraceDetail{}, dataExchangeTraceDetailError(monitoringcontract.TraceDetailErrorDenied, err)
	}
	if request.ContentReference != monitoringmodel.ContentReference("job", request.OwnerExecutionID) {
		return monitoringcontract.TraceDetail{}, dataExchangeTraceDetailError(monitoringcontract.TraceDetailErrorNotFound, nil)
	}

	statement, args, err := query.NewWorkspaceSelectBuilder(s.renderer, "_data_exchange_jobs", principal.WorkspaceID).
		Columns(
			"job_id", "provider", "operation", "object_key", "reference_id", "request_payload", "status",
			"checkpoint_value", "total_value", "result_chunks", "source_sha256", "source_bytes", "source_chunks",
			"artifact_id", "error_code", "attempt_count", "created_at", "updated_at",
		).
		Where(query.Equal("job_id", request.OwnerExecutionID)).Limit(1).Build()
	if err != nil {
		return monitoringcontract.TraceDetail{}, dataExchangeTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, err)
	}
	var row dataExchangeTraceJob
	var createdAt, updatedAt int64
	err = s.db.QueryRowContext(s.Scoped(ctx, principal.WorkspaceID, principal.SubjectID), statement, args...).Scan(
		&row.JobID, &row.Provider, &row.Operation, &row.ObjectKey, &row.ReferenceID, &row.RequestPayload, &row.Status,
		&row.Checkpoint, &row.Total, &row.ResultChunks, &row.SourceSHA256, &row.SourceBytes, &row.SourceChunks,
		&row.ArtifactID, &row.ErrorCode, &row.Attempts, &createdAt, &updatedAt,
	)
	if err == sql.ErrNoRows {
		return monitoringcontract.TraceDetail{}, dataExchangeTraceDetailError(monitoringcontract.TraceDetailErrorNotFound, nil)
	}
	if err != nil {
		return monitoringcontract.TraceDetail{}, dataExchangeTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, err)
	}
	row.CreatedAt, row.UpdatedAt = time.UnixMilli(createdAt).UTC(), time.UnixMilli(updatedAt).UTC()
	if !dataExchangeTraceAttemptExists(row.Status, row.Attempts, *request.Attempt) {
		return monitoringcontract.TraceDetail{}, dataExchangeTraceDetailError(monitoringcontract.TraceDetailErrorNotFound, nil)
	}

	requestSection, err := dataExchangeTraceDetailSection("request", "Job request", map[string]any{
		"provider": row.Provider, "operation": row.Operation, "object_key": row.ObjectKey,
		"reference_id": row.ReferenceID, "payload": dataExchangeTracePayload(row.RequestPayload),
	})
	if err != nil {
		return monitoringcontract.TraceDetail{}, dataExchangeTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, err)
	}
	stateSection, err := dataExchangeTraceDetailSection("state", "Current durable state", map[string]any{
		"status": row.Status, "requested_attempt": *request.Attempt, "failed_attempts": row.Attempts,
		"checkpoint": row.Checkpoint, "total": row.Total, "result_chunks": row.ResultChunks,
		"source":      map[string]any{"sha256": row.SourceSHA256, "bytes": row.SourceBytes, "chunks": row.SourceChunks},
		"artifact_id": row.ArtifactID, "error_code": row.ErrorCode,
		"created_at": row.CreatedAt, "updated_at": row.UpdatedAt,
	})
	if err != nil {
		return monitoringcontract.TraceDetail{}, dataExchangeTraceDetailError(monitoringcontract.TraceDetailErrorUnavailable, err)
	}
	return monitoringcontract.TraceDetail{
		ContractVersion: monitoringcontract.TraceDetailContractVersion,
		Owner:           request.Owner, OwnerExecutionID: request.OwnerExecutionID, ContentReference: request.ContentReference,
		SpanKind: request.SpanKind, Title: "Data Exchange job", Sections: []monitoringcontract.TraceDetailSection{requestSection, stateSection},
		Redacted: true, RetrievedAt: time.Now().UTC(),
	}, nil
}

func dataExchangeTraceAttemptExists(status string, failedAttempts, requested int) bool {
	if requested < 1 {
		return false
	}
	maximum := failedAttempts
	switch strings.TrimSpace(status) {
	case "running", "completed", "cancelled":
		maximum++
	}
	return requested <= maximum
}

func dataExchangeTracePayload(raw []byte) any {
	if len(raw) == 0 {
		return map[string]any{}
	}
	var payload any
	if json.Unmarshal(raw, &payload) != nil {
		return secrets.RedactText(string(raw))
	}
	return payload
}

func dataExchangeTraceDetailSection(key, label string, value any) (monitoringcontract.TraceDetailSection, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return monitoringcontract.TraceDetailSection{}, err
	}
	var decoded any
	if err = json.Unmarshal(raw, &decoded); err != nil {
		return monitoringcontract.TraceDetailSection{}, err
	}
	payload, err := json.Marshal(redactDataExchangeTraceValue(decoded))
	if err != nil {
		return monitoringcontract.TraceDetailSection{}, err
	}
	originalBytes, truncated := int64(len(payload)), false
	if len(payload) > monitoringcontract.TraceDetailMaxSectionBytes {
		digest := sha256.Sum256(payload)
		payload, err = json.Marshal(map[string]any{
			"truncated": true, "original_bytes": originalBytes, "content_sha256": hex.EncodeToString(digest[:]),
		})
		if err != nil {
			return monitoringcontract.TraceDetailSection{}, err
		}
		truncated = true
	}
	digest := sha256.Sum256(payload)
	return monitoringcontract.TraceDetailSection{
		Key: key, Label: label, MediaType: monitoringcontract.TraceDetailMediaTypeJSON, Content: payload,
		PayloadSHA256: hex.EncodeToString(digest[:]), OriginalBytes: originalBytes, Truncated: truncated,
		RedactionLabels: []string{"credential", "runtime_trace_context", "lease", "chunk_content"},
	}, nil
}

func redactDataExchangeTraceValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))
		for key, item := range typed {
			normalized := strings.ToLower(strings.TrimSpace(key))
			if secrets.IsSensitiveKey(key) || normalized == "lease" || normalized == "lease_owner" || normalized == "fencing_token" || normalized == "traceparent" || normalized == "tracestate" || normalized == "request_id" || normalized == "trace_context" || normalized == telemetry.AsyncPayloadKey {
				out[key] = secrets.Redacted
				continue
			}
			out[key] = redactDataExchangeTraceValue(item)
		}
		return out
	case []any:
		out := make([]any, len(typed))
		for index, item := range typed {
			out[index] = redactDataExchangeTraceValue(item)
		}
		return out
	case string:
		return secrets.RedactText(typed)
	default:
		return value
	}
}

func dataExchangeTraceDetailError(code monitoringcontract.TraceDetailErrorCode, err error) error {
	return monitoringcontract.NewTraceDetailError(code, err)
}
