package dataexchange

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	sdk "github.com/domainry/domainry-data-exchange-sdk"
	sharedartifact "github.com/domainry/domainry-foundation/artifact"
	"github.com/domainry/domainry-orm/query"
)

const (
	sharedSubjectRequestsTable       = "_subject_requests"
	sharedSubjectExecutionStepsTable = "_subject_steps"
	lifecycleSubjectOwner            = "lifecycle"
	subjectEraseFenceOperation       = "erase_fence"
	dataExchangeSubjectOwner         = "data_exchange"
	subjectErasePlanOperation        = "erase_plan"
	subjectEraseOperation            = "erase"
)

func sharedSubjectErasureRequestIDs(renderer query.Renderer, tenant, subject string) *query.SelectBuilder {
	return query.NewTenantSelectBuilder(renderer, sharedSubjectRequestsTable, tenant).Columns("request_id").Where(query.And(
		query.NotEqual("request_type", "external_erasure"),
		query.Equal("kind", "erase"),
		query.Equal("resolved_identity", subject),
	))
}

func sharedSubjectFenceRequests(renderer query.Renderer, tenant, subject, request string) *query.SelectBuilder {
	predicates := []query.Predicate{
		query.Equal("owner", lifecycleSubjectOwner),
		query.Equal("operation", subjectEraseFenceOperation),
		query.InSubquery("request_id", sharedSubjectErasureRequestIDs(renderer, tenant, subject)),
	}
	if request != "" {
		predicates = append(predicates, query.Equal("request_id", request))
	}
	return query.NewTenantSelectBuilder(renderer, sharedSubjectExecutionStepsTable, tenant).
		Columns("request_id").Where(query.And(predicates...))
}

type subjectJobPlan struct {
	ID         int64  `json:"id"`
	JobID      string `json:"job_id"`
	Chunks     int    `json:"chunks"`
	ArtifactID string `json:"artifact_id,omitempty"`
}

type subjectErasurePlan struct {
	TenantID  string           `json:"tenant_id"`
	SubjectID string           `json:"subject_id"`
	RequestID string           `json:"request_id"`
	Jobs      []subjectJobPlan `json:"jobs"`
}

type subjectStepQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type subjectStepExecutor interface {
	subjectStepQueryer
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

type persistedSubjectStep struct {
	TenantID    string          `json:"tenant_id"`
	RequestID   string          `json:"request_id"`
	Owner       string          `json:"owner"`
	Operation   string          `json:"operation"`
	Payload     json.RawMessage `json:"payload"`
	CompletedAt int64           `json:"completed_at"`
}

func (s *Store) checkSubjectSubmission(ctx context.Context, tx *sql.Tx, scope sdk.Scope) error {
	if !s.SubjectLifecyclePersistenceBound() {
		return nil
	}
	statement, args, err := sharedSubjectFenceRequests(s.renderer, scope.TenantID, scope.ActorID, "").Limit(1).Build()
	if err != nil {
		return err
	}
	var request string
	if err = tx.QueryRowContext(ctx, statement, args...).Scan(&request); errors.Is(err, sql.ErrNoRows) {
		return nil
	} else if err != nil {
		return err
	}
	return fmt.Errorf("Data Exchange subject is fenced for erasure")
}

func (s *Store) PreviewSubject(ctx context.Context, tenant, subject string) (json.RawMessage, error) {
	ctx = s.Scoped(ctx, tenant, "subject-lifecycle")
	statement, args, err := query.NewTenantSelectBuilder(s.renderer, "_data_exchange_jobs", tenant).
		Columns("id", "job_id", "provider", "operation", "status").Where(query.Equal("actor_id", subject)).OrderBy(query.Ascending("id")).Build()
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []map[string]any{}
	for rows.Next() {
		var id int64
		var jobID, provider, operation, status string
		if err = rows.Scan(&id, &jobID, &provider, &operation, &status); err != nil {
			return nil, err
		}
		items = append(items, map[string]any{"id": id, "job_id": jobID, "provider": provider, "operation": operation, "status": status})
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return json.Marshal(map[string]any{"jobs": items})
}

func (s *Store) sharedSubjectStep(ctx context.Context, executor subjectStepQueryer, tenant, request, operation string) (json.RawMessage, bool, error) {
	statement, args, err := query.NewTenantSelectBuilder(s.renderer, sharedSubjectExecutionStepsTable, tenant).
		Columns("payload_json").Where(query.And(
		query.Equal("request_id", request),
		query.Equal("owner", dataExchangeSubjectOwner),
		query.Equal("operation", operation),
	)).Build()
	if err != nil {
		return nil, false, err
	}
	var raw string
	if err = executor.QueryRowContext(ctx, statement, args...).Scan(&raw); errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	} else if err != nil {
		return nil, false, err
	}
	var step persistedSubjectStep
	if json.Unmarshal([]byte(raw), &step) != nil || step.TenantID != tenant || step.RequestID != request || step.Owner != dataExchangeSubjectOwner || step.Operation != operation || !json.Valid(step.Payload) {
		return nil, false, fmt.Errorf("Data Exchange shared subject execution step invalid")
	}
	return append(json.RawMessage(nil), step.Payload...), true, nil
}

func (s *Store) saveSharedSubjectStep(ctx context.Context, executor subjectStepExecutor, tenant, request, operation string, payload json.RawMessage) error {
	if !json.Valid(payload) {
		return fmt.Errorf("Data Exchange shared subject execution payload invalid")
	}
	if previous, found, err := s.sharedSubjectStep(ctx, executor, tenant, request, operation); err != nil {
		return err
	} else if found {
		if !bytes.Equal(previous, payload) {
			return fmt.Errorf("Data Exchange shared subject execution step payload conflict")
		}
		return nil
	}
	completedAt := time.Now().UTC()
	step := persistedSubjectStep{
		TenantID:    tenant,
		RequestID:   request,
		Owner:       dataExchangeSubjectOwner,
		Operation:   operation,
		Payload:     append(json.RawMessage(nil), payload...),
		CompletedAt: completedAt.UnixMilli(),
	}
	raw, err := json.Marshal(step)
	if err != nil {
		return err
	}
	insert := query.NewTenantInsertBuilder(s.renderer, sharedSubjectExecutionStepsTable, tenant).
		Columns("request_id", "owner", "operation", "payload_json", "completed_at").
		Values(request, dataExchangeSubjectOwner, operation, string(raw), completedAt.UnixMilli())
	_, err = execute(ctx, executor, insert)
	return err
}

func (s *Store) requireSharedSubjectFence(ctx context.Context, executor subjectStepQueryer, request sdk.SubjectErasureRequest) error {
	statement, args, err := sharedSubjectFenceRequests(s.renderer, request.TenantID, request.SubjectID, request.RequestID).Build()
	if err != nil {
		return err
	}
	var fencedRequest string
	if err = executor.QueryRowContext(ctx, statement, args...).Scan(&fencedRequest); errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("Data Exchange erasure requires Lifecycle fence")
	} else if err != nil {
		return err
	}
	return nil
}

func (s *Store) PrepareSubjectErasure(ctx context.Context, request sdk.SubjectErasureRequest) (json.RawMessage, error) {
	if !s.SubjectLifecyclePersistenceBound() {
		return nil, fmt.Errorf("Data Exchange shared subject lifecycle persistence is not bound")
	}
	ctx = s.Scoped(ctx, request.TenantID, "subject-lifecycle")
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if saved, found, err := s.sharedSubjectStep(ctx, tx, request.TenantID, request.RequestID, subjectErasePlanOperation); err != nil {
		return nil, err
	} else if found {
		var previous subjectErasurePlan
		if json.Unmarshal(saved, &previous) != nil || previous.TenantID != request.TenantID || previous.SubjectID != request.SubjectID || previous.RequestID != request.RequestID {
			return nil, fmt.Errorf("Data Exchange shared erasure plan scope mismatch")
		}
		return saved, nil
	}
	if err = s.requireSharedSubjectFence(ctx, tx, request); err != nil {
		return nil, err
	}
	selectJobs := query.NewTenantSelectBuilder(s.renderer, "_data_exchange_jobs", request.TenantID).
		Columns("id", "job_id", "status", "artifact_id").Where(query.Equal("actor_id", request.SubjectID)).OrderBy(query.Ascending("id"))
	if s.engine.Capabilities().RowLock {
		selectJobs.ForUpdate()
	}
	statement, args, err := selectJobs.Build()
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, err
	}
	plan := subjectErasurePlan{TenantID: request.TenantID, SubjectID: request.SubjectID, RequestID: request.RequestID, Jobs: []subjectJobPlan{}}
	for rows.Next() {
		var id int64
		var jobID, status, artifactID string
		if err = rows.Scan(&id, &jobID, &status, &artifactID); err != nil {
			rows.Close()
			return nil, err
		}
		if status == "running" {
			rows.Close()
			return nil, fmt.Errorf("Data Exchange erasure blocked by executing job")
		}
		plan.Jobs = append(plan.Jobs, subjectJobPlan{ID: id, JobID: jobID, ArtifactID: artifactID})
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	// Locking each job before cancelling queued work also fences Claim's CAS.
	// A worker that read a queued row before preparation cannot claim it later.
	for i := range plan.Jobs {
		job := &plan.Jobs[i]
		statement, args, err = query.NewTenantSelectBuilder(s.renderer, "_data_exchange_job_chunks", request.TenantID).
			Projections(query.Project(query.CountAll())).Where(query.Equal("job_id", job.JobID)).Build()
		if err != nil {
			return nil, err
		}
		if err = tx.QueryRowContext(ctx, statement, args...).Scan(&job.Chunks); err != nil {
			return nil, err
		}
		if job.ArtifactID != "" {
			artifact, found, readErr := s.artifacts.ByID(sharedartifact.WithExecutor(ctx, tx), request.TenantID, job.ArtifactID)
			if readErr != nil {
				return nil, readErr
			}
			if !found || artifact.Owner != sharedartifact.OwnerDataExchange || artifact.Kind != "output" {
				return nil, fmt.Errorf("Data Exchange job %s references an invalid shared artifact", job.JobID)
			}
		}
		cancel := query.NewTenantUpdateBuilder(s.renderer, "_data_exchange_jobs", request.TenantID).
			Set("status", "cancelled").Set("error_code", "subject_erasure_pending").Set("next_attempt_at", int64(0)).
			SetExpression("fencing_token", query.Add(query.Column("fencing_token"), query.Value(1))).
			Where(query.And(query.Equal("id", job.ID), query.Equal("actor_id", request.SubjectID), query.Equal("status", "queued")))
		if _, err = execute(ctx, tx, cancel); err != nil {
			return nil, err
		}
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		return nil, err
	}
	if err = s.saveSharedSubjectStep(ctx, tx, request.TenantID, request.RequestID, subjectErasePlanOperation, raw); err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return raw, nil
}

func (s *Store) ErasePreparedSubject(ctx context.Context, request sdk.SubjectErasureRequest, raw json.RawMessage) (json.RawMessage, error) {
	var plan subjectErasurePlan
	if json.Unmarshal(raw, &plan) != nil || plan.TenantID != request.TenantID || plan.SubjectID != request.SubjectID || plan.RequestID != request.RequestID {
		return nil, fmt.Errorf("Data Exchange erasure plan scope mismatch")
	}
	if !s.SubjectLifecyclePersistenceBound() {
		return nil, fmt.Errorf("Data Exchange shared subject lifecycle persistence is not bound")
	}
	ctx = s.Scoped(ctx, request.TenantID, "subject-lifecycle")
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if err = s.requireSharedSubjectFence(ctx, tx, request); err != nil {
		return nil, err
	}
	saved, found, err := s.sharedSubjectStep(ctx, tx, request.TenantID, request.RequestID, subjectErasePlanOperation)
	if err != nil {
		return nil, err
	}
	if !found || !bytes.Equal(saved, raw) {
		return nil, fmt.Errorf("Data Exchange erasure plan differs from shared Lifecycle step")
	}
	if result, completed, err := s.sharedSubjectStep(ctx, tx, request.TenantID, request.RequestID, subjectEraseOperation); err != nil {
		return nil, err
	} else if completed {
		return result, nil
	}
	chunks, artifacts := 0, 0
	for _, job := range plan.Jobs {
		deletion := query.NewTenantDeleteBuilder(s.renderer, "_data_exchange_job_chunks", request.TenantID).Where(query.Equal("job_id", job.JobID))
		if _, err = execute(ctx, tx, deletion); err != nil {
			return nil, err
		}
		if job.ArtifactID != "" {
			sharedContext := sharedartifact.WithExecutor(ctx, tx)
			artifact, found, readErr := s.artifacts.ByID(sharedContext, request.TenantID, job.ArtifactID)
			if readErr != nil {
				return nil, readErr
			}
			if !found || artifact.Owner != sharedartifact.OwnerDataExchange || artifact.Kind != "output" {
				return nil, fmt.Errorf("Data Exchange job %s shared artifact changed after preparation", job.JobID)
			}
			if artifact.Status != sharedartifact.StatusDeleted {
				changed, transitionErr := s.artifacts.Transition(sharedContext, request.TenantID, artifact.ArtifactID, artifact.Status, sharedartifact.StatusDeleted, artifact.ScanStatus, time.Now().UTC())
				if transitionErr != nil {
					return nil, transitionErr
				}
				if !changed {
					return nil, fmt.Errorf("Data Exchange job %s shared artifact changed during erasure", job.JobID)
				}
			}
			artifacts++
		}
		redact := query.NewTenantUpdateBuilder(s.renderer, "_data_exchange_jobs", request.TenantID).
			Set("status", "cancelled").Set("error_code", "subject_erased").Set("request_payload", []byte{}).
			Set("idempotency_key", "erased:"+fingerprint([]byte(job.JobID))).Set("request_sha256", "").
			Set("source_sha256", "").Set("source_bytes", 0).Set("source_chunks", 0).Set("result_chunks", 0).
			Set("checkpoint_value", 0).Set("checkpoint_cursor", "").Set("total_value", 0).
			Set("artifact_id", "").Set("reference_id", "").Set("role_key", "").
			Set("lease_owner", "").Set("lease_expires_at", int64(0)).Set("next_attempt_at", int64(0)).
			SetExpression("fencing_token", query.Add(query.Column("fencing_token"), query.Value(1))).
			Where(query.And(query.Equal("id", job.ID), query.Equal("actor_id", request.SubjectID), query.NotEqual("status", "running")))
		res, err := execute(ctx, tx, redact)
		if err != nil {
			return nil, err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return nil, err
		}
		if affected != 1 {
			return nil, fmt.Errorf("Data Exchange erasure job ownership or execution changed")
		}
		chunks += job.Chunks
	}
	outcome, err := json.Marshal(map[string]any{"request_id": request.RequestID, "jobs_redacted": len(plan.Jobs), "chunks_deleted": chunks, "artifacts_deleted": artifacts})
	if err != nil {
		return nil, err
	}
	if err = s.saveSharedSubjectStep(ctx, tx, request.TenantID, request.RequestID, subjectEraseOperation, outcome); err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return outcome, nil
}
