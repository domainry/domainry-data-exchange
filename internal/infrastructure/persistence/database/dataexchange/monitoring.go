package dataexchange

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/domainry/domainry-data-exchange/internal/monitoringmodel"
	"github.com/domainry/domainry-orm/query"
)

// DataExchangeMonitoringSnapshot aggregates installation-level, low-cardinality
// operational facts from Data Exchange-owned durable tables.
func (s *Store) DataExchangeMonitoringSnapshot(ctx context.Context, now time.Time) (monitoringmodel.PersistenceSnapshot, error) {
	if s == nil || s.db == nil {
		return monitoringmodel.PersistenceSnapshot{}, fmt.Errorf("Data Exchange monitoring store is unavailable")
	}
	now = now.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowMillis := now.UnixMilli()
	windowStart := now.Add(-monitoringmodel.ObservationWindow).UnixMilli()
	queued := query.Equal("status", "queued")
	retrying := query.And(queued, query.GreaterThan("attempt_count", 0))
	live := query.And(query.Equal("status", "running"), query.GreaterThan("lease_expires_at", nowMillis))
	localWorkerLive := query.And(live, query.Equal("lease_owner", s.monitoringWorkerOwner))
	inlineLive := query.And(live, query.Equal("lease_owner", s.monitoringWorkerOwner+":inline"))
	expired := query.And(query.Equal("status", "running"), query.NotEqual("lease_expires_at", int64(0)), query.LessThanOrEqual("lease_expires_at", nowMillis))
	dead := query.Equal("status", "failed")
	actionable := query.Or(queued, expired, dead)
	arrived := query.GreaterThanOrEqual("created_at", windowStart)
	completed := query.And(query.In("status", "completed", "failed", "cancelled"), query.GreaterThanOrEqual("updated_at", windowStart))
	good := query.And(query.Equal("status", "completed"), query.GreaterThanOrEqual("updated_at", windowStart))
	bad := query.And(dead, query.GreaterThanOrEqual("updated_at", windowStart))
	one, zero := int64(1), int64(0)
	count := func(predicate query.Predicate) query.Expression {
		return query.Coalesce(query.Sum(query.CaseWhen(predicate, one).Else(zero)), query.Value(zero))
	}
	statement, args, err := query.NewSelectBuilder(s.renderer, "_data_exchange_jobs").Projections(
		query.Project(count(queued)), query.Project(count(retrying)), query.Project(count(live)), query.Project(count(localWorkerLive)), query.Project(count(inlineLive)),
		query.Project(count(expired)), query.Project(count(dead)), query.Project(count(arrived)), query.Project(count(completed)),
		query.Project(count(good)), query.Project(count(bad)), query.Project(query.Min(query.CaseWhen(actionable, query.Column("created_at")))),
	).Build()
	if err != nil {
		return monitoringmodel.PersistenceSnapshot{}, err
	}
	var snapshot monitoringmodel.PersistenceSnapshot
	var oldest sql.NullInt64
	if err = s.db.QueryRowContext(ctx, statement, args...).Scan(
		&snapshot.Queued, &snapshot.Retrying, &snapshot.Live, &snapshot.LocalWorkerLive, &snapshot.InlineLive,
		&snapshot.Expired, &snapshot.DeadLetters, &snapshot.Arrivals, &snapshot.Completions,
		&snapshot.TerminalGood, &snapshot.TerminalBad, &oldest,
	); err != nil {
		return monitoringmodel.PersistenceSnapshot{}, fmt.Errorf("aggregate Data Exchange job monitoring: %w", err)
	}
	artifactStatement, artifactArgs, err := query.NewSelectBuilder(s.renderer, "_data_exchange_job_chunks").Projections(
		query.Project(query.Coalesce(query.Sum(query.Column("content_bytes")), query.Value(int64(0)))),
	).Build()
	if err != nil {
		return monitoringmodel.PersistenceSnapshot{}, err
	}
	if err = s.db.QueryRowContext(ctx, artifactStatement, artifactArgs...).Scan(&snapshot.ArtifactBytes); err != nil {
		return monitoringmodel.PersistenceSnapshot{}, fmt.Errorf("aggregate Data Exchange artifact monitoring: %w", err)
	}
	snapshot.ObservedAt = now
	snapshot.TerminalTotal = snapshot.TerminalGood + snapshot.TerminalBad
	if oldest.Valid {
		snapshot.OldestRecoveryAt = time.UnixMilli(oldest.Int64).UTC()
	}
	return snapshot, nil
}
