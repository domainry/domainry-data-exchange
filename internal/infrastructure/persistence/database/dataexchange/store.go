package dataexchange

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"strings"
	"sync/atomic"
	"time"

	dataexchange "github.com/domainry/domainry-data-exchange-sdk"
	dataexchangemodel "github.com/domainry/domainry-data-exchange/internal/domain/dataexchange/model"
	dataexchangerepository "github.com/domainry/domainry-data-exchange/internal/domain/dataexchange/repository"
	persistenceengine "github.com/domainry/domainry-data-exchange/internal/infrastructure/persistence"
	sharedartifact "github.com/domainry/domainry-foundation/artifact"
	"github.com/domainry/domainry-foundation/entityid"
	"github.com/domainry/domainry-foundation/requestcontext"
	"github.com/domainry/domainry-foundation/telemetry"
	sharedworkerscope "github.com/domainry/domainry-foundation/workerscope"
	ormdialect "github.com/domainry/domainry-orm/dialect"
	"github.com/domainry/domainry-orm/query"
)

const sourceChunkBytes = 1 << 20

const dataExchangeWorkerScopeOwner = sharedworkerscope.OwnerDataExchange

type Store struct {
	db                    *sql.DB
	engine                persistenceengine.Engine
	renderer              ormdialect.Renderer
	artifacts             sharedartifact.Store
	workerScopes          *sharedworkerscope.Store
	workspaceContext      func(context.Context, string, string) context.Context
	monitoringWorkerOwner string
	subjectLifecycle      atomic.Bool
}

var _ dataexchangerepository.JobRepository = (*Store)(nil)

func NewStore(db *sql.DB, engine persistenceengine.Engine, schema string, artifacts sharedartifact.Store, workspaceContext func(context.Context, string, string) context.Context, monitoringWorkerOwner string) (*Store, error) {
	if engine == nil {
		return nil, fmt.Errorf("Data Exchange database engine is required")
	}
	if artifacts == nil {
		return nil, fmt.Errorf("Data Exchange shared Artifact store is required")
	}
	renderer := engine.Dialect().WithSchema(schema)
	workerOwner := strings.TrimSpace(monitoringWorkerOwner)
	if workerOwner == "" {
		return nil, fmt.Errorf("Data Exchange monitoring worker owner is required")
	}
	return &Store{db: db, engine: engine, renderer: renderer, artifacts: artifacts, workerScopes: sharedworkerscope.NewStore(db, renderer), workspaceContext: workspaceContext, monitoringWorkerOwner: workerOwner}, nil
}
func (s *Store) Scoped(ctx context.Context, workspace, actor string) context.Context {
	if s.workspaceContext != nil {
		return s.workspaceContext(ctx, workspace, actor)
	}
	return ctx
}

func (s *Store) BindSubjectLifecyclePersistence() {
	if s != nil {
		s.subjectLifecycle.Store(true)
	}
}

func (s *Store) SubjectLifecyclePersistenceBound() bool {
	return s != nil && s.subjectLifecycle.Load()
}
func newJobID() (string, error) { return entityid.New("dexjob") }
func fingerprint(parts ...[]byte) string {
	h := sha256.New()
	for _, p := range parts {
		_, _ = h.Write(p)
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func durableTraceContext(ctx context.Context, jobID string) ([]byte, error) {
	ctx = requestcontext.WithOwnerExecutionID(ctx, strings.TrimSpace(jobID))
	encoded, err := json.Marshal(telemetry.CaptureAsyncLink(ctx))
	if err != nil {
		return nil, fmt.Errorf("encode Data Exchange durable trace context: %w", err)
	}
	return encoded, nil
}

type sqlExecer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

type statementBuilder interface {
	Build() (string, []any, error)
}

func execute(ctx context.Context, executor sqlExecer, statement statementBuilder) (sql.Result, error) {
	queryValue, args, err := statement.Build()
	if err != nil {
		return nil, err
	}
	return executor.ExecContext(ctx, queryValue, args...)
}

func (s *Store) registerScope(ctx context.Context, executor sqlExecer, workspace string) error {
	return s.workerScopes.Register(ctx, executor, sharedworkerscope.NewIdentity(dataExchangeWorkerScopeOwner, workspace), time.Now().UTC())
}

type importRequestPayload struct {
	Filename    string          `json:"filename"`
	ContentType string          `json:"content_type"`
	MaxBytes    int64           `json:"max_bytes"`
	Options     json.RawMessage `json:"options,omitempty"`
}

func (s *Store) SubmitImport(ctx context.Context, r dataexchange.ImportRequest) (dataexchange.Job, bool, error) {
	ctx = s.Scoped(ctx, r.Scope.WorkspaceID, r.Scope.ActorID)
	id, err := newJobID()
	if err != nil {
		return dataexchange.Job{}, false, err
	}
	stagingID := fmt.Sprintf("%s:staging:%d", id, time.Now().UTC().UnixNano())
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return dataexchange.Job{}, false, err
	}
	defer tx.Rollback()
	if err = s.checkSubjectSubmission(ctx, tx, r.Scope); err != nil {
		return dataexchange.Job{}, false, err
	}
	limit := r.MaxBytes
	if limit <= 0 {
		limit = 128 << 20
	}
	h := sha256.New()
	buf := make([]byte, sourceChunkBytes)
	var total int64
	chunks := 0
	for {
		n, readErr := r.Source.Read(buf)
		if n > 0 {
			total += int64(n)
			if total > limit {
				return dataexchange.Job{}, false, fmt.Errorf("%w: %d bytes", dataexchange.ErrSourceTooLarge, limit)
			}
			part := append([]byte(nil), buf[:n]...)
			_, _ = h.Write(part)
			digest := sha256.Sum256(part)
			insert := query.NewInsertBuilder(s.renderer, "_data_exchange_job_chunks").
				Columns("workspace_id", "job_id", "direction", "sequence_no", "content", "content_sha256", "content_bytes", "created_at").
				Values(r.Scope.WorkspaceID, stagingID, "source", chunks, part, hex.EncodeToString(digest[:]), len(part), time.Now().UTC().UnixMilli())
			if _, err = execute(ctx, tx, insert); err != nil {
				return dataexchange.Job{}, false, err
			}
			chunks++
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return dataexchange.Job{}, false, fmt.Errorf("%w: %v", dataexchange.ErrSourceUnreadable, readErr)
		}
	}
	sourceHash := hex.EncodeToString(h.Sum(nil))
	payload, err := json.Marshal(importRequestPayload{Filename: r.Filename, ContentType: r.ContentType, MaxBytes: limit, Options: append(json.RawMessage(nil), r.Options...)})
	if err != nil {
		return dataexchange.Job{}, false, fmt.Errorf("encode Data Exchange import request: %w", err)
	}
	requestHash := fingerprint([]byte(r.Provider), []byte(r.ObjectKey), payload, []byte(sourceHash))
	var existingHash string
	lookup, lookupArgs, buildErr := query.NewSelectBuilder(s.renderer, "_data_exchange_jobs").Columns("request_sha256").Where(query.And(
		query.Equal("workspace_id", r.Scope.WorkspaceID), query.Equal("provider", r.Provider), query.Equal("operation", "import"),
		query.Equal("actor_id", r.Scope.ActorID),
		query.Equal("object_key", r.ObjectKey), query.Equal("idempotency_key", r.IdempotencyKey),
	)).Build()
	if buildErr != nil {
		return dataexchange.Job{}, false, buildErr
	}
	lookupErr := tx.QueryRowContext(ctx, lookup, lookupArgs...).Scan(&existingHash)
	if lookupErr == nil {
		if existingHash != requestHash {
			return dataexchange.Job{}, false, fmt.Errorf("%w with a different source", dataexchange.ErrIdempotencyKeyReused)
		}
		_ = tx.Rollback()
		existing, ok := s.lookupIdempotent(ctx, r.Scope, r.Provider, "import", r.ObjectKey, r.IdempotencyKey)
		if !ok {
			return dataexchange.Job{}, false, fmt.Errorf("Data Exchange idempotent import disappeared")
		}
		return existing, true, nil
	}
	if !errors.Is(lookupErr, sql.ErrNoRows) {
		return dataexchange.Job{}, false, lookupErr
	}
	now := time.Now().UTC()
	traceContext, err := durableTraceContext(ctx, id)
	if err != nil {
		return dataexchange.Job{}, false, err
	}
	insertJob := query.NewInsertBuilder(s.renderer, "_data_exchange_jobs").
		Columns("job_id", "workspace_id", "provider", "operation", "object_key", "idempotency_key", "request_sha256", "request_payload", "trace_context", "status", "source_sha256", "source_bytes", "source_chunks", "actor_id", "role_key", "created_at", "updated_at").
		Values(id, r.Scope.WorkspaceID, r.Provider, "import", r.ObjectKey, r.IdempotencyKey, requestHash, payload, traceContext, "queued", sourceHash, total, chunks, r.Scope.ActorID, r.Scope.RoleKey, now.UnixMilli(), now.UnixMilli())
	if _, err = execute(ctx, tx, insertJob); err != nil {
		_ = tx.Rollback()
		if existing, ok := s.lookupIdempotent(ctx, r.Scope, r.Provider, "import", r.ObjectKey, r.IdempotencyKey); ok {
			hash, hashErr := s.requestHash(ctx, existing.JobID)
			if hashErr == nil && hash == requestHash {
				return existing, true, nil
			}
			return dataexchange.Job{}, false, fmt.Errorf("%w with a different source", dataexchange.ErrIdempotencyKeyReused)
		}
		return dataexchange.Job{}, false, err
	}
	move := query.NewUpdateBuilder(s.renderer, "_data_exchange_job_chunks").Set("job_id", id).Where(query.And(
		query.Equal("workspace_id", r.Scope.WorkspaceID), query.Equal("job_id", stagingID), query.Equal("direction", "source"),
	))
	if _, err = execute(ctx, tx, move); err != nil {
		return dataexchange.Job{}, false, err
	}
	if err = s.registerScope(ctx, tx, r.Scope.WorkspaceID); err != nil {
		return dataexchange.Job{}, false, err
	}
	if err = tx.Commit(); err != nil {
		return dataexchange.Job{}, false, err
	}
	created, ok := s.lookupIdempotent(ctx, r.Scope, r.Provider, "import", r.ObjectKey, r.IdempotencyKey)
	if !ok {
		return dataexchange.Job{}, false, fmt.Errorf("Data Exchange inserted import job disappeared")
	}
	return created, false, nil
}

func (s *Store) requestHash(ctx context.Context, id string) (string, error) {
	var value string
	queryValue, args, err := query.NewSelectBuilder(s.renderer, "_data_exchange_jobs").Columns("request_sha256").Where(query.Equal("job_id", id)).Build()
	if err != nil {
		return "", err
	}
	err = s.db.QueryRowContext(ctx, queryValue, args...).Scan(&value)
	return value, err
}

func (s *Store) SubmitExport(ctx context.Context, r dataexchange.ExportRequest) (dataexchange.Job, bool, error) {
	ctx = s.Scoped(ctx, r.Scope.WorkspaceID, r.Scope.ActorID)
	id, idErr := newJobID()
	if idErr != nil {
		return dataexchange.Job{}, false, idErr
	}
	payload := r.Options
	if payload == nil {
		payload = []byte{}
	}
	hash := fingerprint([]byte(r.Provider), []byte(r.ObjectKey), []byte(strings.TrimSpace(r.ReferenceID)), payload)
	now := time.Now().UTC()
	traceContext, traceErr := durableTraceContext(ctx, id)
	if traceErr != nil {
		return dataexchange.Job{}, false, traceErr
	}
	tx, beginErr := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if beginErr != nil {
		return dataexchange.Job{}, false, beginErr
	}
	defer tx.Rollback()
	if err := s.checkSubjectSubmission(ctx, tx, r.Scope); err != nil {
		return dataexchange.Job{}, false, err
	}
	insertJob := query.NewInsertBuilder(s.renderer, "_data_exchange_jobs").
		Columns("job_id", "workspace_id", "provider", "operation", "object_key", "idempotency_key", "request_sha256", "request_payload", "trace_context", "status", "artifact_id", "actor_id", "role_key", "reference_id", "created_at", "updated_at").
		Values(id, r.Scope.WorkspaceID, r.Provider, "export", r.ObjectKey, r.IdempotencyKey, hash, payload, traceContext, "queued", "", r.Scope.ActorID, r.Scope.RoleKey, strings.TrimSpace(r.ReferenceID), now.UnixMilli(), now.UnixMilli())
	_, err := execute(ctx, tx, insertJob)
	if err != nil {
		_ = tx.Rollback()
		if j, ok := s.lookupIdempotent(ctx, r.Scope, r.Provider, "export", r.ObjectKey, r.IdempotencyKey); ok {
			existing, _ := s.requestHash(ctx, j.JobID)
			if existing != hash {
				return dataexchange.Job{}, false, fmt.Errorf("%w with a different request", dataexchange.ErrIdempotencyKeyReused)
			}
			return j, true, nil
		}
		return dataexchange.Job{}, false, err
	}
	if err = s.registerScope(ctx, tx, r.Scope.WorkspaceID); err != nil {
		return dataexchange.Job{}, false, err
	}
	if err = tx.Commit(); err != nil {
		return dataexchange.Job{}, false, err
	}
	created, ok := s.lookupIdempotent(ctx, r.Scope, r.Provider, "export", r.ObjectKey, r.IdempotencyKey)
	if !ok {
		return dataexchange.Job{}, false, fmt.Errorf("Data Exchange inserted export job disappeared")
	}
	return created, false, nil
}

type scanner interface{ Scan(...any) error }

var jobColumns = []string{"id", "job_id", "provider", "operation", "status", "checkpoint_value", "checkpoint_cursor", "total_value", "result_chunks", "artifact_id", "error_code", "created_at", "updated_at", "workspace_id", "object_key", "actor_id", "role_key", "reference_id", "request_payload"}

func scanJob(row scanner) (dataexchange.Job, error) {
	var j dataexchange.Job
	var created, updated int64
	var options []byte
	err := row.Scan(&j.ID, &j.JobID, &j.Provider, &j.Operation, &j.Status, &j.Checkpoint, &j.Cursor, &j.Total, &j.ResultChunks, &j.ArtifactID, &j.ErrorCode, &created, &updated, &j.WorkspaceID, &j.ObjectKey, &j.ActorID, &j.RoleKey, &j.ReferenceID, &options)
	if err != nil {
		return j, err
	}
	j.Options = append([]byte(nil), options...)
	if j.Operation == "import" {
		var payload importRequestPayload
		if json.Unmarshal(options, &payload) == nil {
			j.Options = append([]byte(nil), payload.Options...)
		}
	}
	j.CreatedAt = time.UnixMilli(created).UTC()
	j.UpdatedAt = time.UnixMilli(updated).UTC()
	return j, nil
}
func (s *Store) lookupIdempotent(ctx context.Context, scope dataexchange.Scope, provider, operation, objectKey, key string) (dataexchange.Job, bool) {
	queryValue, args, err := query.NewSelectBuilder(s.renderer, "_data_exchange_jobs").Columns(jobColumns...).Where(query.And(
		query.Equal("workspace_id", scope.WorkspaceID), query.Equal("provider", provider), query.Equal("operation", operation),
		query.Equal("actor_id", scope.ActorID),
		query.Equal("object_key", objectKey), query.Equal("idempotency_key", key),
	)).Build()
	if err != nil {
		return dataexchange.Job{}, false
	}
	j, e := scanJob(s.db.QueryRowContext(ctx, queryValue, args...))
	return j, e == nil
}
func (s *Store) Job(ctx context.Context, r dataexchange.JobRequest, access dataexchangemodel.JobAccess) (dataexchange.Job, error) {
	access = access.Normalized()
	if !jobAccessMatchesScope(r, access) {
		return dataexchange.Job{}, dataexchange.ErrJobNotFound
	}
	ctx = s.Scoped(ctx, r.Scope.WorkspaceID, r.Scope.ActorID)
	queryValue, args, err := s.jobSelect(r, access, false).Build()
	if err != nil {
		return dataexchange.Job{}, err
	}
	job, err := scanJob(s.db.QueryRowContext(ctx, queryValue, args...))
	if errors.Is(err, sql.ErrNoRows) {
		return dataexchange.Job{}, dataexchange.ErrJobNotFound
	}
	return job, err
}

func (s *Store) Jobs(ctx context.Context, r dataexchange.JobListRequest, access dataexchangemodel.JobAccess) ([]dataexchange.Job, error) {
	access = access.Normalized()
	if access.WorkspaceID == "" || access.OwnerActorID == "" || access.WorkspaceID != strings.TrimSpace(r.Scope.WorkspaceID) || access.OwnerActorID != strings.TrimSpace(r.Scope.ActorID) {
		return nil, dataexchange.ErrJobNotFound
	}
	limit := r.Limit
	if limit == 0 {
		limit = 50
	}
	predicates := []query.Predicate{query.Equal("actor_id", access.OwnerActorID)}
	if provider := strings.TrimSpace(r.Provider); provider != "" {
		predicates = append(predicates, query.Equal("provider", provider))
	}
	if operation := strings.TrimSpace(r.Operation); operation != "" {
		predicates = append(predicates, query.Equal("operation", operation))
	}
	if status := strings.TrimSpace(r.Status); status != "" {
		predicates = append(predicates, query.Equal("status", status))
	}
	statement, args, err := query.NewWorkspaceSelectBuilder(s.renderer, "_data_exchange_jobs", access.WorkspaceID).
		Columns(jobColumns...).Where(query.And(predicates...)).OrderBy(query.Descending("created_at"), query.Descending("id")).Limit(limit).Build()
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(s.Scoped(ctx, r.Scope.WorkspaceID, r.Scope.ActorID), statement, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	jobs := make([]dataexchange.Job, 0)
	for rows.Next() {
		job, scanErr := scanJob(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		jobs = append(jobs, job)
	}
	return jobs, rows.Err()
}
func (s *Store) Cancel(ctx context.Context, r dataexchange.JobRequest, access dataexchangemodel.JobAccess) (dataexchange.Job, error) {
	access = access.Normalized()
	if !jobAccessMatchesScope(r, access) {
		return dataexchange.Job{}, dataexchange.ErrJobNotFound
	}
	ctx = s.Scoped(ctx, r.Scope.WorkspaceID, r.Scope.ActorID)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return dataexchange.Job{}, err
	}
	defer tx.Rollback()

	selectQuery, selectArgs, err := s.jobSelect(r, access, true).Build()
	if err != nil {
		return dataexchange.Job{}, err
	}
	selected, err := scanJob(tx.QueryRowContext(ctx, selectQuery, selectArgs...))
	if errors.Is(err, sql.ErrNoRows) {
		return dataexchange.Job{}, dataexchange.ErrJobNotFound
	}
	if err != nil {
		return dataexchange.Job{}, err
	}
	if selected.Status == "queued" || selected.Status == "running" {
		update := query.NewWorkspaceUpdateBuilder(s.renderer, "_data_exchange_jobs", access.WorkspaceID).
			Set("status", "cancelled").Set("updated_at", time.Now().UTC().UnixMilli()).
			Where(query.And(jobCandidatePredicate(r, access, ""), query.In("status", "queued", "running")))
		result, updateErr := execute(ctx, tx, update)
		if updateErr != nil {
			return dataexchange.Job{}, updateErr
		}
		updated, rowsErr := result.RowsAffected()
		if rowsErr != nil {
			return dataexchange.Job{}, rowsErr
		}
		if updated != 1 {
			return dataexchange.Job{}, dataexchange.ErrJobNotFound
		}
	}
	readQuery, readArgs, err := s.jobSelect(r, access, false).Build()
	if err != nil {
		return dataexchange.Job{}, err
	}
	job, err := scanJob(tx.QueryRowContext(ctx, readQuery, readArgs...))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return dataexchange.Job{}, dataexchange.ErrJobNotFound
		}
		return dataexchange.Job{}, err
	}
	if err = tx.Commit(); err != nil {
		return dataexchange.Job{}, err
	}
	return job, nil
}

func (s *Store) jobSelect(r dataexchange.JobRequest, access dataexchangemodel.JobAccess, lock bool) *query.SelectBuilder {
	selectBuilder := query.NewWorkspaceSelectBuilder(s.renderer, "_data_exchange_jobs", access.WorkspaceID).
		Columns(jobColumns...).Where(jobCandidatePredicate(r, access, ""))
	if lock && s.engine.Capabilities().RowLock {
		selectBuilder.ForUpdate()
	}
	return selectBuilder
}

func jobCandidatePredicate(r dataexchange.JobRequest, access dataexchangemodel.JobAccess, alias string) query.Predicate {
	predicates := []query.Predicate{
		columnEqual(alias, "job_id", strings.TrimSpace(r.JobID)),
		columnEqual(alias, "actor_id", access.OwnerActorID),
	}
	if provider := strings.TrimSpace(r.Provider); provider != "" {
		predicates = append(predicates, columnEqual(alias, "provider", provider))
	}
	if operation := strings.TrimSpace(r.Operation); operation != "" {
		predicates = append(predicates, columnEqual(alias, "operation", operation))
	}
	return query.And(predicates...)
}

func jobAccessMatchesScope(r dataexchange.JobRequest, access dataexchangemodel.JobAccess) bool {
	return access.WorkspaceID != "" && access.OwnerActorID != "" &&
		access.WorkspaceID == strings.TrimSpace(r.Scope.WorkspaceID) && access.OwnerActorID == strings.TrimSpace(r.Scope.ActorID)
}

func columnEqual(alias, column string, value any) query.Predicate {
	if alias == "" {
		return query.Equal(column, value)
	}
	return query.EqualValue(query.QualifiedColumn(alias, column), value)
}

func (s *Store) Claim(ctx context.Context, owner string, ttl time.Duration) (dataexchangemodel.WorkItem, bool, error) {
	workspaces, err := s.workerScopes.ScopeKeys(ctx, nil, sharedworkerscope.ScopeQuery{Owner: dataExchangeWorkerScopeOwner, Order: sharedworkerscope.UpdatedAtAscending})
	if err != nil {
		return dataexchangemodel.WorkItem{}, false, err
	}
	for _, workspace := range workspaces {
		item, found, claimErr := s.claimWorkspace(s.Scoped(ctx, workspace, owner), workspace, owner, ttl, nil)
		if claimErr != nil {
			return dataexchangemodel.WorkItem{}, false, claimErr
		}
		if found {
			return item, true, nil
		}
	}
	return dataexchangemodel.WorkItem{}, false, nil
}

func (s *Store) ClaimJob(ctx context.Context, request dataexchange.JobRequest, owner string, ttl time.Duration) (dataexchangemodel.WorkItem, bool, error) {
	if err := request.Validate(); err != nil {
		return dataexchangemodel.WorkItem{}, false, err
	}
	workspace := strings.TrimSpace(request.Scope.WorkspaceID)
	return s.claimWorkspace(s.Scoped(ctx, workspace, owner), workspace, owner, ttl, &request)
}

func (s *Store) claimWorkspace(ctx context.Context, workspace, owner string, ttl time.Duration, request *dataexchange.JobRequest) (dataexchangemodel.WorkItem, bool, error) {
	var x dataexchangemodel.WorkItem
	var created, updated int64
	now := time.Now().UTC()
	readyQueued := query.And(query.Equal("status", "queued"), query.Or(
		query.Equal("next_attempt_at", int64(0)), query.LessThan("next_attempt_at", now.UnixMilli()),
	))
	claimable := query.Or(
		readyQueued,
		query.And(query.Equal("status", "running"), query.NotEqual("lease_expires_at", int64(0)), query.LessThan("lease_expires_at", now.UnixMilli())),
	)
	candidate := []query.Predicate{query.Equal("workspace_id", workspace), claimable}
	if request != nil {
		candidate = append(candidate,
			query.Equal("job_id", strings.TrimSpace(request.JobID)),
			query.Equal("actor_id", strings.TrimSpace(request.Scope.ActorID)),
		)
		if provider := strings.TrimSpace(request.Provider); provider != "" {
			candidate = append(candidate, query.Equal("provider", provider))
		}
		if operation := strings.TrimSpace(request.Operation); operation != "" {
			candidate = append(candidate, query.Equal("operation", operation))
		}
	}
	claimCandidate := query.And(candidate...)
	queryValue, args, buildErr := query.NewSelectBuilder(s.renderer, "_data_exchange_jobs").
		Columns("id", "job_id", "provider", "operation", "status", "checkpoint_value", "checkpoint_cursor", "total_value", "result_chunks", "fencing_token", "artifact_id", "error_code", "created_at", "updated_at", "workspace_id", "actor_id", "role_key", "reference_id", "object_key", "request_payload", "trace_context", "attempt_count").
		Where(claimCandidate).OrderBy(query.Ascending("created_at")).Limit(1).Build()
	if buildErr != nil {
		return x, false, buildErr
	}
	err := s.db.QueryRowContext(ctx, queryValue, args...).Scan(&x.Job.ID, &x.Job.JobID, &x.Job.Provider, &x.Job.Operation, &x.Job.Status, &x.Job.Checkpoint, &x.Job.Cursor, &x.Job.Total, &x.Job.ResultChunks, &x.Job.FencingToken, &x.Job.ArtifactID, &x.Job.ErrorCode, &created, &updated, &x.Scope.WorkspaceID, &x.Scope.ActorID, &x.Scope.RoleKey, &x.Job.ReferenceID, &x.ObjectKey, &x.Payload, &x.TraceContext, &x.Attempts)
	if errors.Is(err, sql.ErrNoRows) {
		return x, false, nil
	}
	if err != nil {
		return x, false, err
	}
	x.Job.CreatedAt = time.UnixMilli(created).UTC()
	x.Job.UpdatedAt = time.UnixMilli(updated).UTC()
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	update := query.NewUpdateBuilder(s.renderer, "_data_exchange_jobs").
		Set("status", "running").Set("lease_owner", owner).Set("lease_expires_at", now.Add(ttl).UnixMilli()).
		Set("next_attempt_at", int64(0)).
		SetExpression("fencing_token", query.Add(query.Column("fencing_token"), query.Value(1))).
		Set("updated_at", now.UnixMilli()).
		Where(query.And(query.Equal("id", x.Job.ID), claimCandidate))
	res, err := execute(ctx, s.db, update)
	if err != nil {
		return x, false, err
	}
	n, _ := res.RowsAffected()
	if n != 1 {
		return x, false, nil
	}
	x.Job.Status = "running"
	x.Job.FencingToken++
	x.Job.LeaseOwner = owner
	return x, true, nil
}

func streamRows(rows *sql.Rows) (io.ReadCloser, error) {
	pr, pw := io.Pipe()
	go func() {
		defer rows.Close()
		for rows.Next() {
			var b []byte
			var expectedSHA string
			if e := rows.Scan(&b, &expectedSHA); e != nil {
				_ = pw.CloseWithError(e)
				return
			}
			digest := sha256.Sum256(b)
			if !strings.EqualFold(hex.EncodeToString(digest[:]), strings.TrimSpace(expectedSHA)) {
				_ = pw.CloseWithError(fmt.Errorf("%w: chunk SHA-256 mismatch", dataexchange.ErrContentCorrupt))
				return
			}
			if _, e := pw.Write(b); e != nil {
				return
			}
		}
		_ = pw.CloseWithError(rows.Err())
	}()
	return pr, nil
}
func (s *Store) Chunks(ctx context.Context, workspace, job, direction string) (io.ReadCloser, error) {
	ctx = s.Scoped(ctx, workspace, "data-exchange-worker")
	queryValue, args, e := query.NewSelectBuilder(s.renderer, "_data_exchange_job_chunks").Columns("content", "content_sha256").Where(query.And(
		query.Equal("workspace_id", workspace), query.Equal("job_id", job), query.Equal("direction", direction),
	)).OrderBy(query.Ascending("sequence_no")).Build()
	if e != nil {
		return nil, e
	}
	rows, e := s.db.QueryContext(ctx, queryValue, args...)
	if e != nil {
		return nil, e
	}
	return streamRows(rows)
}
func (s *Store) ResultIdentity(ctx context.Context, workspace, job string) (string, int64, error) {
	reader, err := s.Chunks(ctx, workspace, job, "result")
	if err != nil {
		return "", 0, err
	}
	defer reader.Close()
	h := sha256.New()
	size, err := io.Copy(h, reader)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), size, nil
}
func (s *Store) CommitResultPage(ctx context.Context, x dataexchangemodel.WorkItem, seq int, content []byte, nextCursor string, checkpoint, total int) error {
	ctx = s.Scoped(ctx, x.Scope.WorkspaceID, "data-exchange-worker")
	d := sha256.Sum256(content)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	insert := query.NewInsertBuilder(s.renderer, "_data_exchange_job_chunks").
		Columns("workspace_id", "job_id", "direction", "sequence_no", "content", "content_sha256", "content_bytes", "created_at").
		Values(x.Scope.WorkspaceID, x.Job.JobID, "result", seq, content, hex.EncodeToString(d[:]), len(content), time.Now().UTC().UnixMilli())
	if _, err = execute(ctx, tx, insert); err != nil {
		return err
	}
	update := query.NewUpdateBuilder(s.renderer, "_data_exchange_jobs").
		Set("checkpoint_value", checkpoint).Set("checkpoint_cursor", nextCursor).Set("total_value", total).Set("result_chunks", seq+1).
		Set("updated_at", time.Now().UTC().UnixMilli()).Where(fencedJob(x))
	result, err := execute(ctx, tx, update)
	if err != nil {
		return err
	}
	updated, _ := result.RowsAffected()
	if updated != 1 {
		return fmt.Errorf("Data Exchange job %s fencing token is stale", x.Job.JobID)
	}
	return tx.Commit()
}
func (s *Store) Progress(ctx context.Context, x dataexchangemodel.WorkItem, checkpoint, total int) error {
	update := query.NewUpdateBuilder(s.renderer, "_data_exchange_jobs").Set("checkpoint_value", checkpoint).Set("total_value", total).
		Set("updated_at", time.Now().UTC().UnixMilli()).Where(fencedJob(x))
	result, e := execute(ctx, s.db, update)
	if e != nil {
		return e
	}
	updated, _ := result.RowsAffected()
	if updated != 1 {
		return fmt.Errorf("Data Exchange job %s fencing token is stale", x.Job.JobID)
	}
	return nil
}

func fencedJob(x dataexchangemodel.WorkItem) query.Predicate {
	return query.And(query.Equal("id", x.Job.ID), query.Equal("status", "running"), query.Equal("lease_owner", x.Job.LeaseOwner), query.Equal("fencing_token", x.Job.FencingToken))
}

func (s *Store) Complete(ctx context.Context, x dataexchangemodel.WorkItem, a *dataexchangemodel.ArtifactRecord) error {
	ctx = s.Scoped(ctx, x.Scope.WorkspaceID, "data-exchange-worker")
	tx, e := s.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	aid := ""
	if a != nil {
		now := time.Now().UTC()
		metadata, binding, buildErr := dataExchangeArtifact(x, *a, now)
		if buildErr != nil {
			return buildErr
		}
		sharedContext := sharedartifact.WithExecutor(ctx, tx)
		persisted, _, registerErr := s.artifacts.Register(sharedContext, metadata)
		if registerErr != nil {
			return registerErr
		}
		if persisted.ArtifactID != metadata.ArtifactID || persisted.Owner != sharedartifact.OwnerDataExchange || persisted.Kind != "output" {
			return fmt.Errorf("Data Exchange shared artifact identity conflict")
		}
		binding.ArtifactID = persisted.ArtifactID
		if _, _, e = s.artifacts.Bind(sharedContext, binding); e != nil {
			return e
		}
		aid = persisted.ArtifactID
	}
	update := query.NewUpdateBuilder(s.renderer, "_data_exchange_jobs").Set("status", "completed").Set("artifact_id", aid).
		Set("error_code", "").Set("next_attempt_at", int64(0)).Set("lease_owner", "").Set("lease_expires_at", int64(0)).
		Set("updated_at", time.Now().UTC().UnixMilli()).Where(fencedJob(x))
	result, e := execute(ctx, tx, update)
	if e != nil {
		return e
	}
	updated, _ := result.RowsAffected()
	if updated != 1 {
		return fmt.Errorf("Data Exchange job %s is no longer running", x.Job.JobID)
	}
	return tx.Commit()
}

func dataExchangeArtifact(x dataexchangemodel.WorkItem, value dataexchangemodel.ArtifactRecord, now time.Time) (sharedartifact.Artifact, sharedartifact.Binding, error) {
	metadata, err := json.Marshal(map[string]string{
		"job_id": x.Job.JobID, "provider": x.Job.Provider, "operation": x.Job.Operation, "object_key": x.ObjectKey,
	})
	if err != nil {
		return sharedartifact.Artifact{}, sharedartifact.Binding{}, err
	}
	return sharedartifact.Artifact{
		ArtifactID: value.ArtifactID, WorkspaceID: x.Scope.WorkspaceID, Owner: sharedartifact.OwnerDataExchange, Kind: "output",
		IdempotencyKey: "job:" + x.Job.JobID + ":output", CreatedBy: "data-exchange-worker",
		Filename: value.Filename, MediaType: value.ContentType, ContentSHA256: value.SHA256, SizeBytes: value.Size,
		StorageReference: "data-exchange-job-chunks:" + x.Scope.WorkspaceID + ":" + x.Job.JobID + ":result",
		Status:           sharedartifact.StatusAvailable, ExpiresAt: value.ExpiresAt, ScanStatus: sharedartifact.ScanNotRequired,
		Metadata: metadata, CreatedAt: now, UpdatedAt: now,
	}, sharedartifact.Binding{
		WorkspaceID: x.Scope.WorkspaceID, ArtifactID: value.ArtifactID, Owner: sharedartifact.OwnerDataExchange,
		Kind: sharedartifact.BindingJob, ResourceType: "data_exchange_job", ResourceID: x.Job.JobID,
		Metadata: json.RawMessage(`{}`), CreatedAt: now,
	}, nil
}
func (s *Store) Fail(ctx context.Context, x dataexchangemodel.WorkItem, plan dataexchangemodel.FailurePlan) error {
	now := time.Now().UTC()
	next := int64(0)
	if !plan.NextAttemptAt.IsZero() {
		next = plan.NextAttemptAt.UTC().UnixMilli()
	}
	update := query.NewUpdateBuilder(s.renderer, "_data_exchange_jobs").Set("status", plan.Status).Set("error_code", plan.Code).
		Set("attempt_count", plan.Attempts).Set("next_attempt_at", next).Set("lease_owner", "").Set("lease_expires_at", int64(0)).
		Set("updated_at", now.UnixMilli()).Where(fencedJob(x))
	result, err := execute(ctx, s.db, update)
	if err != nil {
		return err
	}
	updated, _ := result.RowsAffected()
	if updated != 1 {
		return fmt.Errorf("Data Exchange job %s fencing token is stale", x.Job.JobID)
	}
	return nil
}

func (s *Store) Heartbeat(ctx context.Context, x dataexchangemodel.WorkItem, ttl time.Duration) error {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	now := time.Now().UTC()
	update := query.NewUpdateBuilder(s.renderer, "_data_exchange_jobs").Set("lease_expires_at", now.Add(ttl).UnixMilli()).
		Set("updated_at", now.UnixMilli()).Where(fencedJob(x))
	result, err := execute(ctx, s.db, update)
	if err != nil {
		return err
	}
	updated, _ := result.RowsAffected()
	if updated != 1 {
		return fmt.Errorf("Data Exchange job %s fencing token is stale", x.Job.JobID)
	}
	return nil
}
func (s *Store) Artifact(ctx context.Context, r dataexchange.JobRequest, access dataexchangemodel.JobAccess) (dataexchange.Artifact, error) {
	access = access.Normalized()
	if !jobAccessMatchesScope(r, access) {
		return dataexchange.Artifact{}, dataexchange.ErrJobNotFound
	}
	ctx = s.Scoped(ctx, r.Scope.WorkspaceID, r.Scope.ActorID)
	job, err := s.Job(ctx, r, access)
	if err != nil || job.Status != "completed" || strings.TrimSpace(job.ArtifactID) == "" {
		return dataexchange.Artifact{}, dataexchange.ErrJobNotFound
	}
	stored, found, err := s.artifacts.ByID(ctx, access.WorkspaceID, job.ArtifactID)
	if err != nil {
		return dataexchange.Artifact{}, err
	}
	if !found || stored.Owner != sharedartifact.OwnerDataExchange || stored.Kind != "output" {
		return dataexchange.Artifact{}, dataexchange.ErrJobNotFound
	}
	bindings, err := s.artifacts.Bindings(ctx, access.WorkspaceID, stored.ArtifactID)
	if err != nil {
		return dataexchange.Artifact{}, err
	}
	bound := false
	for _, binding := range bindings {
		if binding.Owner == sharedartifact.OwnerDataExchange && binding.Kind == sharedartifact.BindingJob && binding.ResourceType == "data_exchange_job" && binding.ResourceID == job.JobID {
			bound = true
			break
		}
	}
	if !bound {
		return dataexchange.Artifact{}, fmt.Errorf("%w: shared artifact has no Data Exchange job binding", dataexchange.ErrContentCorrupt)
	}
	a := dataexchange.Artifact{ID: stored.ID, ArtifactID: stored.ArtifactID, Filename: stored.Filename, ContentType: stored.MediaType, SHA256: stored.ContentSHA256, Size: stored.SizeBytes, ExpiresAt: stored.ExpiresAt}
	if a.Size < 0 || strings.TrimSpace(a.SHA256) == "" || stored.Status == sharedartifact.StatusDeleted || stored.Status == sharedartifact.StatusRejected {
		return dataexchange.Artifact{}, fmt.Errorf("%w: artifact metadata is invalid", dataexchange.ErrContentCorrupt)
	}
	if stored.Status == sharedartifact.StatusExpired || !time.Now().UTC().Before(a.ExpiresAt) {
		a.Content = errorReadCloser{err: dataexchange.ErrArtifactExpired}
		return a, nil
	}
	if stored.Status != sharedartifact.StatusAvailable {
		return dataexchange.Artifact{}, fmt.Errorf("%w: artifact is unavailable", dataexchange.ErrContentCorrupt)
	}
	content, err := s.Chunks(ctx, r.Scope.WorkspaceID, r.JobID, "result")
	if err != nil {
		return a, err
	}
	a.Content = &verifyingReadCloser{source: content, digest: sha256.New(), expectedSHA: strings.ToLower(strings.TrimSpace(a.SHA256)), expectedSize: a.Size}
	return a, nil
}

type errorReadCloser struct{ err error }

func (r errorReadCloser) Read([]byte) (int, error) { return 0, r.err }
func (errorReadCloser) Close() error               { return nil }

type verifyingReadCloser struct {
	source       io.ReadCloser
	digest       hash.Hash
	expectedSHA  string
	expectedSize int64
	read         int64
	verified     bool
}

func (r *verifyingReadCloser) Read(buffer []byte) (int, error) {
	if r == nil || r.source == nil {
		return 0, io.ErrClosedPipe
	}
	n, err := r.source.Read(buffer)
	if n > 0 {
		r.read += int64(n)
		_, _ = r.digest.Write(buffer[:n])
	}
	if r.read > r.expectedSize {
		return n, fmt.Errorf("%w: artifact size exceeds %d bytes", dataexchange.ErrContentCorrupt, r.expectedSize)
	}
	if err == io.EOF && !r.verified {
		r.verified = true
		actualSHA := hex.EncodeToString(r.digest.Sum(nil))
		if r.read != r.expectedSize || !strings.EqualFold(actualSHA, r.expectedSHA) {
			return n, fmt.Errorf("%w: artifact identity mismatch", dataexchange.ErrContentCorrupt)
		}
	}
	return n, err
}

func (r *verifyingReadCloser) Close() error {
	if r == nil || r.source == nil {
		return nil
	}
	return r.source.Close()
}
