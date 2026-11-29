package dataexchange

import (
	"database/sql"
	"fmt"
	"testing"
	"time"

	persistenceengine "github.com/domainry/domainry-data-exchange/internal/infrastructure/persistence"
	persistenceschema "github.com/domainry/domainry-data-exchange/internal/infrastructure/persistence/database/schema"
	_ "modernc.org/sqlite"
)

func TestMonitoringSnapshotReadsDurableJobAndArtifactFacts(t *testing.T) {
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
	store := &Store{db: database, renderer: engine.Dialect().WithSchema(""), monitoringWorkerOwner: "runtime:app"}
	now := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
	insertMonitoringJob(t, database, "queued", "", 0, now.Add(time.Minute), now.Add(-time.Minute), now.Add(-time.Minute))
	insertMonitoringJob(t, database, "queued", "", 1, now.Add(time.Minute), now.Add(-2*time.Minute), now.Add(-time.Minute))
	insertMonitoringJob(t, database, "running", "runtime:app", 0, now.Add(time.Minute), now.Add(-3*time.Minute), now.Add(-time.Minute))
	insertMonitoringJob(t, database, "running", "runtime:app:inline", 0, now.Add(time.Minute), now.Add(-3*time.Minute), now.Add(-time.Minute))
	insertMonitoringJob(t, database, "running", "other", 1, now.Add(-time.Minute), now.Add(-4*time.Minute), now.Add(-time.Minute))
	insertMonitoringJob(t, database, "failed", "", 3, now, now.Add(-4*time.Minute), now.Add(-time.Minute))
	insertMonitoringJob(t, database, "completed", "", 0, now, now.Add(-2*time.Minute), now.Add(-time.Minute))
	insertMonitoringJob(t, database, "cancelled", "", 0, now, now.Add(-time.Minute), now.Add(-time.Minute))
	if _, err = database.Exec(`INSERT INTO _data_exchange_job_chunks (workspace_id,job_id,direction,sequence_no,content,content_sha256,content_bytes,created_at) VALUES (?,?,?,?,?,?,?,?)`, "workspace", "job-content", "result", 0, []byte("payload"), "sha", 7, now.UnixMilli()); err != nil {
		t.Fatal(err)
	}

	snapshot, err := store.DataExchangeMonitoringSnapshot(t.Context(), now)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Queued != 2 || snapshot.Retrying != 1 || snapshot.Live != 2 || snapshot.LocalWorkerLive != 1 || snapshot.InlineLive != 1 || snapshot.Expired != 1 || snapshot.DeadLetters != 1 {
		t.Fatalf("job snapshot=%+v", snapshot)
	}
	if snapshot.Arrivals != 8 || snapshot.Completions != 3 || snapshot.TerminalTotal != 2 || snapshot.TerminalGood != 1 || snapshot.TerminalBad != 1 || snapshot.ArtifactBytes != 7 || !snapshot.OldestRecoveryAt.Equal(now.Add(-4*time.Minute)) {
		t.Fatalf("aggregate snapshot=%+v", snapshot)
	}
}

var monitoringRowSequence int

func insertMonitoringJob(t *testing.T, database *sql.DB, status, owner string, attempts int, leaseExpires, createdAt, updatedAt time.Time) {
	t.Helper()
	monitoringRowSequence++
	id := fmt.Sprintf("job-%d", monitoringRowSequence)
	_, err := database.Exec(`INSERT INTO _data_exchange_jobs (job_id,workspace_id,provider,operation,object_key,idempotency_key,request_sha256,request_payload,status,lease_owner,lease_expires_at,actor_id,created_at,updated_at,attempt_count) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, id, "workspace", "records", "export", "record", id, "hash", `{}`, status, owner, leaseExpires.UnixMilli(), "actor", createdAt.UnixMilli(), updatedAt.UnixMilli(), attempts)
	if err != nil {
		t.Fatal(err)
	}
}
