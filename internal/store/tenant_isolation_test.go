package store

// tenant_isolation_test.go walks EVERY scoped method on Store from the wrong
// tenant's scope and asserts it reads nothing and writes nothing.
//
// internal/api's TestTenantIsolation is the end-to-end proof over the routes a
// caller can actually reach; this is the exhaustive one. It exists because
// several tables — chunk_state, verifications-by-item, transfer_items-by-item
// — have no route that names them directly today, so an end-to-end test
// cannot reach them at all. "Unreachable today" is exactly the invariant a
// future route breaks quietly, so the guards are asserted here rather than
// assumed.
//
// Two shapes of assertion, applied per method:
//
//   - READS must come back empty, and a single-row read must come back with
//     the same pgx.ErrNoRows a nonexistent id produces. Never a different
//     error: "wrong tenant" and "no such row" have to be indistinguishable,
//     or the difference itself tells a caller that an id they guessed belongs
//     to somebody.
//   - WRITES must be no-ops, verified by reading the row back IN ITS OWN
//     TENANT afterwards and finding it unchanged. Asserting only that the
//     call returned nil would pass just as happily against an UPDATE that hit
//     every row in the table.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/deziss/movexa/pkg/movexatypes"
)

// isoFixture is one tenant's full vertical slice of state: a job, a run, a
// plan item, a transfer item with two chunks and a verification, a connector
// config, and an audit row — i.e. at least one row in every table this change
// scopes.
type isoFixture struct {
	tenantID    uuid.UUID
	tenantName  string
	scope       Scope
	jobID       uuid.UUID
	runID       uuid.UUID
	itemID      uuid.UUID
	configName  string
	auditTarget string
}

func newIsoTenant(t *testing.T, s *Store, label string) isoFixture {
	t.Helper()
	ctx := context.Background()
	name := fmt.Sprintf("store-iso-%s-%d", label, time.Now().UnixNano())
	tenant, err := s.CreateTenant(ctx, name)
	if err != nil {
		t.Fatalf("CreateTenant(%q): %v", name, err)
	}
	f := isoFixture{tenantID: tenant.ID, tenantName: tenant.Name, scope: ForTenant(tenant.ID)}

	job, err := s.CreateJob(ctx, f.scope, "iso-job-"+label, movexatypes.JobSpec{
		Version: "1", Name: "iso-" + label, Mode: movexatypes.ModeOneshot,
		Source: movexatypes.EndpointSpec{URI: "file:///tmp/src"},
		Dest:   movexatypes.EndpointSpec{URI: "file:///tmp/dst"},
	}, "", "iso-suite")
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	f.jobID = job.ID

	run, err := s.CreateRun(ctx, f.scope, job.ID)
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	f.runID = run.ID

	if _, err := s.InsertPlanItem(ctx, f.scope, run.ID, movexatypes.PlanItem{
		Key: "iso-" + label + ".bin", Op: movexatypes.OpCreate, Reason: "new", Bytes: 4096,
	}); err != nil {
		t.Fatalf("InsertPlanItem: %v", err)
	}

	item, err := s.InsertTransferItem(ctx, f.scope, run.ID, TransferItemSeed{
		SrcKey: "iso-" + label + ".bin", DstKey: "iso-" + label + ".bin",
		Size: 4096, Mode: movexatypes.ItemChunked, ChunkSize: 2048,
	})
	if err != nil {
		t.Fatalf("InsertTransferItem: %v", err)
	}
	f.itemID = item.ID

	if err := s.InitChunkStates(ctx, f.scope, item.ID, []ChunkSeed{
		{PartNum: 1, Offset: 0, Length: 2048},
		{PartNum: 2, Offset: 2048, Length: 2048},
	}); err != nil {
		t.Fatalf("InitChunkStates: %v", err)
	}
	if err := s.UpsertChunkStates(ctx, f.scope, []ChunkUpdate{{
		ItemID: item.ID, PartNum: 1, Offset: 0, Length: 2048,
		Status: movexatypes.ChunkDone, Digest: []byte("iso-digest-" + label), ETag: "etag-" + label,
	}}); err != nil {
		t.Fatalf("UpsertChunkStates: %v", err)
	}
	if _, err := s.InsertVerification(ctx, f.scope, movexatypes.VerifyResult{
		ItemID: item.ID, Level: movexatypes.LevelL1, OK: true, Method: "blake3", Detail: "iso-" + label,
	}); err != nil {
		t.Fatalf("InsertVerification: %v", err)
	}

	f.configName = "iso-config-" + label
	if _, err := s.CreateConnectorConfig(ctx, f.scope, f.configName, "s3",
		[]byte(fmt.Sprintf(`{"marker":%q}`, label)), "env:ISO_"+label); err != nil {
		t.Fatalf("CreateConnectorConfig: %v", err)
	}
	t.Cleanup(func() { _, _ = s.DeleteConnectorConfig(context.Background(), f.scope, f.configName) })

	f.auditTarget = "iso-audit-target-" + name
	if err := s.InsertAuditLog(ctx, f.scope, "actor-"+label, "iso.test", f.auditTarget, []byte("{}")); err != nil {
		t.Fatalf("InsertAuditLog: %v", err)
	}
	return f
}

// wantNoRows asserts err is the store's not-found — the same answer a
// nonexistent id gives. Anything else is a distinguishable error, i.e. a leak.
func wantNoRows(t *testing.T, method string, err error) {
	t.Helper()
	if err == nil {
		t.Errorf("%s from the wrong tenant returned a row; want %v", method, pgx.ErrNoRows)
		return
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		t.Errorf("%s from the wrong tenant returned %v; want %v (a distinguishable error is itself a leak)",
			method, err, pgx.ErrNoRows)
	}
}

func TestTenantIsolationAcrossEveryScopedStoreMethod(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()

	a := newIsoTenant(t, s, "a")
	b := newIsoTenant(t, s, "b")
	// Everything below is "tenant A's scope reaching for tenant B's rows".
	A, cross := a.scope, CrossTenant()

	// --- Jobs: direct jobs.tenant_id column -------------------------------
	t.Run("jobs", func(t *testing.T) {
		foreignErr := func() error { _, err := s.GetJob(ctx, A, b.jobID); return err }()
		ghostErr := func() error { _, err := s.GetJob(ctx, A, uuid.New()); return err }()
		wantNoRows(t, "GetJob", foreignErr)
		if fmt.Sprint(foreignErr) != fmt.Sprint(ghostErr) {
			t.Errorf("GetJob: another tenant's job errored %v but a nonexistent job errored %v — distinguishable",
				foreignErr, ghostErr)
		}

		jobs, err := s.ListJobs(ctx, A)
		if err != nil {
			t.Fatalf("ListJobs: %v", err)
		}
		for _, j := range jobs {
			if j.ID == b.jobID {
				t.Errorf("ListJobs leaked tenant B's job %s", b.jobID)
			}
		}
		if len(jobs) != 1 || jobs[0].ID != a.jobID {
			t.Errorf("ListJobs returned %d rows, want exactly tenant A's 1", len(jobs))
		}

		deleted, err := s.DeleteJob(ctx, A, b.jobID)
		if err != nil || deleted {
			t.Errorf("DeleteJob(other tenant's job) = (%v, %v), want (false, nil)", deleted, err)
		}
		_, err = s.UpdateJob(ctx, A, b.jobID, "stolen", movexatypes.JobSpec{Version: "1"}, "")
		wantNoRows(t, "UpdateJob", err)

		// B's job survived, name intact.
		job, err := s.GetJob(ctx, b.scope, b.jobID)
		if err != nil {
			t.Fatalf("tenant B's job is gone after tenant A's delete/update attempts: %v", err)
		}
		if job.Name == "stolen" {
			t.Error("tenant A's UpdateJob rewrote tenant B's job name")
		}
	})

	// --- Runs: join through jobs.tenant_id --------------------------------
	t.Run("runs", func(t *testing.T) {
		_, err := s.CreateRun(ctx, A, b.jobID)
		wantNoRows(t, "CreateRun", err)

		_, err = s.GetRun(ctx, A, b.runID)
		wantNoRows(t, "GetRun", err)

		_, err = s.GetLastRunForJob(ctx, A, b.jobID)
		wantNoRows(t, "GetLastRunForJob", err)

		last, err := s.GetLastRun(ctx, A)
		if err != nil {
			t.Fatalf("GetLastRun: %v", err)
		}
		if last.ID == b.runID {
			t.Error("GetLastRun handed tenant A tenant B's most recent run — `movexa resume --last` would move its bytes")
		}

		runs, err := s.ListRuns(ctx, A, &b.jobID, "", 100)
		if err != nil {
			t.Fatalf("ListRuns: %v", err)
		}
		if len(runs) != 0 {
			t.Errorf("ListRuns with tenant B's job_id returned %d rows, want 0", len(runs))
		}
		runs, err = s.ListRuns(ctx, A, nil, "", 100)
		if err != nil {
			t.Fatalf("ListRuns: %v", err)
		}
		for _, r := range runs {
			if r.ID == b.runID {
				t.Errorf("ListRuns leaked tenant B's run %s", b.runID)
			}
		}

		_, err = s.SetRunPlanned(ctx, A, b.runID, "stream", []byte(`{}`), 999, 9, nil)
		wantNoRows(t, "SetRunPlanned", err)
		_, err = s.ClaimRunByID(ctx, A, b.runID, "thief")
		wantNoRows(t, "ClaimRunByID", err)

		renewed, err := s.RenewLease(ctx, A, b.runID, "thief")
		if err != nil || renewed {
			t.Errorf("RenewLease(other tenant's run) = (%v, %v), want (false, nil)", renewed, err)
		}
		if err := s.UpdateRunProgress(ctx, A, b.runID, 12345, 99); err != nil {
			t.Errorf("UpdateRunProgress(other tenant's run) errored instead of no-opping: %v", err)
		}
		if err := s.SetRunVerifying(ctx, A, b.runID); err != nil {
			t.Errorf("SetRunVerifying(other tenant's run) errored instead of no-opping: %v", err)
		}
		if err := s.SetRunStatus(ctx, A, b.runID, movexatypes.RunCancelled, "hijacked"); err != nil {
			t.Errorf("SetRunStatus(other tenant's run) errored instead of no-opping: %v", err)
		}

		// Nothing above touched B's run.
		run, err := s.GetRun(ctx, b.scope, b.runID)
		if err != nil {
			t.Fatalf("GetRun in B's own scope: %v", err)
		}
		if run.Status != "planning" {
			t.Errorf("tenant B's run status = %q, want the untouched %q", run.Status, "planning")
		}
		if run.BytesDone != 0 || run.ItemsDone != 0 {
			t.Errorf("tenant A's UpdateRunProgress wrote to tenant B's run (%d bytes, %d items)",
				run.BytesDone, run.ItemsDone)
		}
		if run.WorkerID != nil {
			t.Errorf("tenant A's ClaimRunByID stamped tenant B's run with worker %q", *run.WorkerID)
		}
		if StrOrEmpty(run.Error) == "hijacked" {
			t.Error("tenant A's SetRunStatus wrote an error onto tenant B's run")
		}
	})

	// --- Plan items: join run_id -> runs.job_id -> jobs.tenant_id ---------
	t.Run("plan_items", func(t *testing.T) {
		_, err := s.InsertPlanItem(ctx, A, b.runID, movexatypes.PlanItem{
			Key: "planted.bin", Op: movexatypes.OpCreate, Reason: "x",
		})
		wantNoRows(t, "InsertPlanItem", err)
		_, err = s.BulkInsertPlanItems(ctx, A, b.runID, []movexatypes.PlanItem{
			{Key: "planted2.bin", Op: movexatypes.OpCreate, Reason: "x"},
		})
		wantNoRows(t, "BulkInsertPlanItems", err)

		items, err := s.ListPlanItems(ctx, A, b.runID)
		if err != nil || len(items) != 0 {
			t.Errorf("ListPlanItems(other tenant's run) = (%d rows, %v), want (0, nil)", len(items), err)
		}
		items, err = s.ListPlanItemsByOp(ctx, A, b.runID, movexatypes.OpCreate)
		if err != nil || len(items) != 0 {
			t.Errorf("ListPlanItemsByOp(other tenant's run) = (%d rows, %v), want (0, nil)", len(items), err)
		}
		counts, totalBytes, err := s.PlanCounts(ctx, A, b.runID)
		if err != nil || counts != (movexatypes.PlanCounts{}) || totalBytes != 0 {
			t.Errorf("PlanCounts(other tenant's run) = (%+v, %d, %v), want all zero", counts, totalBytes, err)
		}
		n, err := s.DeletePlanItems(ctx, A, b.runID)
		if err != nil || n != 0 {
			t.Errorf("DeletePlanItems(other tenant's run) deleted %d rows (err %v), want 0", n, err)
		}

		// B still has exactly its own one plan item, and nothing was planted.
		items, err = s.ListPlanItems(ctx, b.scope, b.runID)
		if err != nil {
			t.Fatal(err)
		}
		if len(items) != 1 || items[0].SrcKey != "iso-b.bin" {
			t.Errorf("tenant B's plan items = %d rows, want its own 1 (tenant A deleted or planted)", len(items))
		}
	})

	// --- Transfer items: run-keyed and item-keyed joins -------------------
	t.Run("transfer_items", func(t *testing.T) {
		_, err := s.InsertTransferItem(ctx, A, b.runID, TransferItemSeed{
			SrcKey: "planted", DstKey: "planted", Mode: movexatypes.ItemWhole,
		})
		wantNoRows(t, "InsertTransferItem", err)
		_, err = s.BulkInsertTransferItems(ctx, A, b.runID, []TransferItemSeed{
			{SrcKey: "planted2", DstKey: "planted2", Mode: movexatypes.ItemWhole},
		})
		wantNoRows(t, "BulkInsertTransferItems", err)

		_, err = s.GetTransferItem(ctx, A, b.itemID)
		wantNoRows(t, "GetTransferItem", err)
		_, err = s.ClaimTransferItem(ctx, A, b.runID)
		wantNoRows(t, "ClaimTransferItem", err)

		list, err := s.ListTransferItems(ctx, A, b.runID)
		if err != nil || len(list) != 0 {
			t.Errorf("ListTransferItems(other tenant's run) = (%d rows, %v), want (0, nil)", len(list), err)
		}
		list, err = s.ListItemsForResume(ctx, A, b.runID)
		if err != nil || len(list) != 0 {
			t.Errorf("ListItemsForResume(other tenant's run) = (%d rows, %v), want (0, nil)", len(list), err)
		}
		byStatus, err := s.TransferItemCounts(ctx, A, b.runID)
		if err != nil || len(byStatus) != 0 {
			t.Errorf("TransferItemCounts(other tenant's run) = (%v, %v), want (empty, nil)", byStatus, err)
		}

		writes := map[string]func() error{
			"SetTransferItemDstTemp":     func() error { return s.SetTransferItemDstTemp(ctx, A, b.itemID, "/tmp/hijack") },
			"UpdateTransferItemProgress": func() error { return s.UpdateTransferItemProgress(ctx, A, b.itemID, 4096) },
			"SetTransferItemVerifying":   func() error { return s.SetTransferItemVerifying(ctx, A, b.itemID) },
			"CompleteTransferItem":       func() error { return s.CompleteTransferItem(ctx, A, b.itemID, []byte("forged")) },
			"FailTransferItem":           func() error { return s.FailTransferItem(ctx, A, b.itemID) },
			"ResetTransferItemToPending": func() error { return s.ResetTransferItemToPending(ctx, A, b.itemID) },
		}
		for name, call := range writes {
			if err := call(); err != nil {
				t.Errorf("%s(other tenant's item) errored instead of no-opping: %v", name, err)
			}
		}

		item, err := s.GetTransferItem(ctx, b.scope, b.itemID)
		if err != nil {
			t.Fatalf("GetTransferItem in B's own scope: %v", err)
		}
		if item.Status != "pending" {
			t.Errorf("tenant B's item status = %q, want the untouched %q", item.Status, "pending")
		}
		if StrOrEmpty(item.DstTemp) != "" {
			t.Errorf("tenant A wrote dst_temp %q onto tenant B's item", StrOrEmpty(item.DstTemp))
		}
		if item.BytesDone != 0 || item.Attempts != 0 {
			t.Errorf("tenant A moved tenant B's item counters (bytes=%d attempts=%d)", item.BytesDone, item.Attempts)
		}
		if bytes.Equal(item.ActualDigest, []byte("forged")) {
			t.Error("tenant A wrote a digest onto tenant B's item")
		}
		list, err = s.ListTransferItems(ctx, b.scope, b.runID)
		if err != nil {
			t.Fatal(err)
		}
		if len(list) != 1 {
			t.Errorf("tenant B has %d transfer items, want its own 1 (tenant A planted rows)", len(list))
		}
	})

	// --- Chunk state: item -> run -> job join (three hops) ----------------
	t.Run("chunk_state", func(t *testing.T) {
		chunks, err := s.GetChunkStatesForItem(ctx, A, b.itemID)
		if err != nil || len(chunks) != 0 {
			t.Errorf("GetChunkStatesForItem(other tenant's item) = (%d rows, %v), want (0, nil)", len(chunks), err)
		}
		done, total, err := s.CountDoneChunks(ctx, A, b.itemID)
		if err != nil || done != 0 || total != 0 {
			t.Errorf("CountDoneChunks(other tenant's item) = (%d, %d, %v), want (0, 0, nil)", done, total, err)
		}

		if err := s.InitChunkStates(ctx, A, b.itemID, []ChunkSeed{{PartNum: 99, Offset: 0, Length: 1}}); err != nil {
			t.Errorf("InitChunkStates(other tenant's item) errored instead of no-opping: %v", err)
		}
		if err := s.UpsertChunkStates(ctx, A, []ChunkUpdate{{
			ItemID: b.itemID, PartNum: 1, Offset: 0, Length: 2048,
			Status: movexatypes.ChunkPending, Digest: []byte("forged"), ETag: "forged",
		}}); err != nil {
			t.Errorf("UpsertChunkStates(other tenant's item) errored instead of no-opping: %v", err)
		}
		if err := s.ResetChunkStatesToPending(ctx, A, b.itemID, []int32{1, 2}); err != nil {
			t.Errorf("ResetChunkStatesToPending(other tenant's item) errored instead of no-opping: %v", err)
		}
		n, err := s.DeleteChunkStatesForItem(ctx, A, b.itemID)
		if err != nil || n != 0 {
			t.Errorf("DeleteChunkStatesForItem(other tenant's item) deleted %d rows (err %v), want 0", n, err)
		}

		// B's two chunks are intact, part 1 still 'done' with its own digest.
		chunks, err = s.GetChunkStatesForItem(ctx, b.scope, b.itemID)
		if err != nil {
			t.Fatal(err)
		}
		if len(chunks) != 2 {
			t.Fatalf("tenant B has %d chunk rows, want its own 2 (tenant A deleted or planted)", len(chunks))
		}
		if chunks[0].Status != "done" || !bytes.Equal(chunks[0].Digest, []byte("iso-digest-b")) {
			t.Errorf("tenant A rewrote tenant B's chunk 1: status=%q digest=%q", chunks[0].Status, chunks[0].Digest)
		}
	})

	// --- Verifications: item -> run -> job join ---------------------------
	t.Run("verifications", func(t *testing.T) {
		_, err := s.InsertVerification(ctx, A, movexatypes.VerifyResult{
			ItemID: b.itemID, Level: movexatypes.LevelL1, OK: false, Method: "forged", Detail: "planted",
		})
		wantNoRows(t, "InsertVerification", err)

		vs, err := s.ListVerificationsForRun(ctx, A, b.runID)
		if err != nil || len(vs) != 0 {
			t.Errorf("ListVerificationsForRun(other tenant's run) = (%d rows, %v), want (0, nil)", len(vs), err)
		}
		vs, err = s.ListVerificationsForItem(ctx, A, b.itemID)
		if err != nil || len(vs) != 0 {
			t.Errorf("ListVerificationsForItem(other tenant's item) = (%d rows, %v), want (0, nil)", len(vs), err)
		}

		vs, err = s.ListVerificationsForItem(ctx, b.scope, b.itemID)
		if err != nil {
			t.Fatal(err)
		}
		if len(vs) != 1 || StrOrEmpty(vs[0].Detail) != "iso-b" {
			t.Errorf("tenant B's verifications = %d rows, want its own 1 (tenant A planted one)", len(vs))
		}
	})

	// --- Connector config: direct connector_config.tenant_id column -------
	t.Run("connector_config", func(t *testing.T) {
		_, err := s.GetConnectorConfigByName(ctx, A, b.configName)
		wantNoRows(t, "GetConnectorConfigByName", err)

		configs, err := s.ListConnectorConfigs(ctx, A)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range configs {
			if c.Name == b.configName {
				t.Errorf("ListConnectorConfigs leaked tenant B's config %q", b.configName)
			}
		}

		deleted, err := s.DeleteConnectorConfig(ctx, A, b.configName)
		if err != nil || deleted {
			t.Errorf("DeleteConnectorConfig(other tenant's config) = (%v, %v), want (false, nil)", deleted, err)
		}
		_, err = s.SetConnectorConfigOAuthToken(ctx, A, b.configName, []byte(`{"access_token":"stolen"}`))
		wantNoRows(t, "SetConnectorConfigOAuthToken", err)

		c, err := s.GetConnectorConfigByName(ctx, b.scope, b.configName)
		if err != nil {
			t.Fatalf("tenant B's config is gone after tenant A's attempts: %v", err)
		}
		if len(c.OauthToken) != 0 {
			t.Errorf("tenant A wrote an OAuth token onto tenant B's config: %s", c.OauthToken)
		}
	})

	// --- Audit log: direct audit_log.tenant_id column ---------------------
	t.Run("audit_log", func(t *testing.T) {
		rows, err := s.ListAuditLog(ctx, A, b.auditTarget, 100)
		if err != nil || len(rows) != 0 {
			t.Errorf("ListAuditLog(tenant B's target) = (%d rows, %v), want (0, nil)", len(rows), err)
		}
		rows, err = s.ListAuditLog(ctx, A, "", 500)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rows {
			if r.TenantID != a.tenantID {
				t.Fatalf("ListAuditLog returned a row belonging to tenant %s, not %s", r.TenantID, a.tenantID)
			}
		}
		// Non-vacuous: B's own row is there.
		rows, err = s.ListAuditLog(ctx, b.scope, b.auditTarget, 100)
		if err != nil || len(rows) != 1 {
			t.Fatalf("tenant B's own audit row is unreadable (%d rows, %v) — the assertion above is vacuous",
				len(rows), err)
		}
	})

	// --- The super-admin / cross-tenant scope sees and acts on both --------
	t.Run("cross_tenant_scope_sees_and_acts_on_both", func(t *testing.T) {
		for label, f := range map[string]isoFixture{"a": a, "b": b} {
			if _, err := s.GetJob(ctx, cross, f.jobID); err != nil {
				t.Errorf("cross-tenant GetJob(%s) failed: %v", label, err)
			}
			if _, err := s.GetRun(ctx, cross, f.runID); err != nil {
				t.Errorf("cross-tenant GetRun(%s) failed: %v", label, err)
			}
			if _, err := s.GetTransferItem(ctx, cross, f.itemID); err != nil {
				t.Errorf("cross-tenant GetTransferItem(%s) failed: %v", label, err)
			}
			if chunks, err := s.GetChunkStatesForItem(ctx, cross, f.itemID); err != nil || len(chunks) != 2 {
				t.Errorf("cross-tenant GetChunkStatesForItem(%s) = (%d rows, %v), want (2, nil)", label, len(chunks), err)
			}
			if vs, err := s.ListVerificationsForRun(ctx, cross, f.runID); err != nil || len(vs) != 1 {
				t.Errorf("cross-tenant ListVerificationsForRun(%s) = (%d rows, %v), want (1, nil)", label, len(vs), err)
			}
			if rows, err := s.ListAuditLog(ctx, cross, f.auditTarget, 10); err != nil || len(rows) != 1 {
				t.Errorf("cross-tenant ListAuditLog(%s) = (%d rows, %v), want (1, nil)", label, len(rows), err)
			}
		}
		// ...and can act: cancel B's run from the cross-tenant scope, which is
		// the genuine ops case the nil-TenantID principal exists for.
		if err := s.SetRunStatus(ctx, cross, b.runID, movexatypes.RunCancelled, "ops"); err != nil {
			t.Fatalf("cross-tenant SetRunStatus: %v", err)
		}
		run, err := s.GetRun(ctx, b.scope, b.runID)
		if err != nil {
			t.Fatal(err)
		}
		if run.Status != "cancelled" {
			t.Errorf("run status after a cross-tenant cancel = %q, want cancelled", run.Status)
		}
	})

	// --- The zero Scope fails closed --------------------------------------
	t.Run("the_zero_Scope_is_rejected_never_treated_as_cross_tenant", func(t *testing.T) {
		var zero Scope
		if zero.Valid() {
			t.Fatal("the zero Scope reports itself valid")
		}
		checks := map[string]func() error{
			"GetJob":                  func() error { _, err := s.GetJob(ctx, zero, a.jobID); return err },
			"ListJobs":                func() error { _, err := s.ListJobs(ctx, zero); return err },
			"DeleteJob":               func() error { _, err := s.DeleteJob(ctx, zero, a.jobID); return err },
			"GetRun":                  func() error { _, err := s.GetRun(ctx, zero, a.runID); return err },
			"GetLastRun":              func() error { _, err := s.GetLastRun(ctx, zero); return err },
			"ListRuns":                func() error { _, err := s.ListRuns(ctx, zero, nil, "", 10); return err },
			"ClaimRunByID":            func() error { _, err := s.ClaimRunByID(ctx, zero, a.runID, "x"); return err },
			"RenewLease":              func() error { _, err := s.RenewLease(ctx, zero, a.runID, "x"); return err },
			"ListPlanItems":           func() error { _, err := s.ListPlanItems(ctx, zero, a.runID); return err },
			"BulkInsertPlanItems":     func() error { _, err := s.BulkInsertPlanItems(ctx, zero, a.runID, nil); return err },
			"ListTransferItems":       func() error { _, err := s.ListTransferItems(ctx, zero, a.runID); return err },
			"GetTransferItem":         func() error { _, err := s.GetTransferItem(ctx, zero, a.itemID); return err },
			"ClaimTransferItem":       func() error { _, err := s.ClaimTransferItem(ctx, zero, a.runID); return err },
			"GetChunkStatesForItem":   func() error { _, err := s.GetChunkStatesForItem(ctx, zero, a.itemID); return err },
			"CountDoneChunks":         func() error { _, _, err := s.CountDoneChunks(ctx, zero, a.itemID); return err },
			"UpsertChunkStates":       func() error { return s.UpsertChunkStates(ctx, zero, []ChunkUpdate{{ItemID: a.itemID}}) },
			"ListVerificationsForRun": func() error { _, err := s.ListVerificationsForRun(ctx, zero, a.runID); return err },
			"ListConnectorConfigs":    func() error { _, err := s.ListConnectorConfigs(ctx, zero); return err },
			"ListAuditLog":            func() error { _, err := s.ListAuditLog(ctx, zero, "", 10); return err },
			"SetRunStatus":            func() error { return s.SetRunStatus(ctx, zero, a.runID, movexatypes.RunDone, "") },
			"CreateJob":               func() error { _, err := s.CreateJob(ctx, zero, "x", movexatypes.JobSpec{}, "", ""); return err },
			"InsertAuditLog":          func() error { return s.InsertAuditLog(ctx, zero, "x", "y", "z", []byte("{}")) },
		}
		for name, call := range checks {
			if err := call(); !errors.Is(err, ErrNoScope) {
				t.Errorf("%s with the zero Scope returned %v, want ErrNoScope — a forgotten scope must never be "+
					"silently treated as cross-tenant", name, err)
			}
		}
	})

	// --- A cross-tenant scope refuses an ambiguous by-name operation ------
	t.Run("cross_tenant_by_name_lookups_refuse_an_ambiguous_match", func(t *testing.T) {
		const shared = "iso-ambiguous-config"
		for _, f := range []isoFixture{a, b} {
			if _, err := s.CreateConnectorConfig(ctx, f.scope, shared, "s3", []byte(`{}`), ""); err != nil {
				t.Fatalf("CreateConnectorConfig(%s, %q): %v — per-tenant name uniqueness is not in place",
					f.tenantName, shared, err)
			}
		}
		t.Cleanup(func() {
			for _, f := range []isoFixture{a, b} {
				_, _ = s.DeleteConnectorConfig(context.Background(), f.scope, shared)
			}
		})

		if _, err := s.GetConnectorConfigByName(ctx, cross, shared); !errors.Is(err, ErrAmbiguousAcrossTenants) {
			t.Errorf("cross-tenant GetConnectorConfigByName on a shared name = %v, want ErrAmbiguousAcrossTenants "+
				"(picking one arbitrarily would read an arbitrary tenant's credentials)", err)
		}
		if _, err := s.SetConnectorConfigOAuthToken(ctx, cross, shared, []byte(`{"access_token":"x"}`)); !errors.Is(err, ErrAmbiguousAcrossTenants) {
			t.Errorf("cross-tenant SetConnectorConfigOAuthToken on a shared name = %v, want ErrAmbiguousAcrossTenants", err)
		}
		if _, err := s.DeleteConnectorConfig(ctx, cross, shared); !errors.Is(err, ErrAmbiguousAcrossTenants) {
			t.Errorf("cross-tenant DeleteConnectorConfig on a shared name = %v, want ErrAmbiguousAcrossTenants", err)
		}
		// The refused OAuth write must have left BOTH rows untouched — that is
		// what the explicit transaction in SetConnectorConfigOAuthToken buys.
		for _, f := range []isoFixture{a, b} {
			c, err := s.GetConnectorConfigByName(ctx, f.scope, shared)
			if err != nil {
				t.Fatalf("GetConnectorConfigByName(%s): %v", f.tenantName, err)
			}
			if len(c.OauthToken) != 0 {
				t.Errorf("the refused cross-tenant OAuth write still landed on tenant %s: %s", f.tenantName, c.OauthToken)
			}
		}
	})
}
