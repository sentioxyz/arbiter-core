package snode

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/housegate/housegate/pkg/lthash"
	"github.com/housegate/housegate/pkg/replay/payloadexec"

	"github.com/sentioxyz/arbiter-core"
)

const testEncoding = "clickhouse-native-data-v1"

func stagedRequest(payload []byte) PrepareRequest {
	return PrepareRequest{
		Envelope:        intakeEnvelope(payload),
		PayloadEncoding: testEncoding,
		Revision:        54460,
	}
}

func TestPrepareLocalStatement_CleanPath(t *testing.T) {
	ctx := context.Background()
	conn := requireCH(t)
	schema := intakeSchema()
	cfg := testConfigS(t)
	cfg.Tables = []payloadexec.TableSchema{schema}
	cfg.SchemaRoot = payloadexec.SchemaRoot(cfg.NetworkID, cfg.Tables)
	role, claims := newIntakeHarness(t, conn, cfg)
	createIntakeTable(t, conn, role, schema)

	payload := nativePayload(t, pv{"p0", 1}, pv{"p0", 2})
	req := stagedRequest(payload)
	res, err := role.PrepareLocalStatement(ctx, req, payload)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if res.Lifecycle != LifecycleUnsafeWritten || res.SourceNode != cfg.NodeID {
		t.Fatalf("result header: %+v", res)
	}
	if res.PayloadRef != req.Envelope.PayloadRef ||
		res.PayloadHash != req.Envelope.PayloadHash ||
		res.PayloadLength != req.Envelope.PayloadLength ||
		res.PayloadEncoding != testEncoding ||
		res.Revision != 54460 {
		t.Fatalf("payload quintuple must echo verbatim: %+v", res)
	}
	if len(res.CandidateParts) == 0 || len(res.PartitionNewPartSums) == 0 || res.SourceClaimRoot == "" {
		t.Fatalf("claim material missing: %+v", res)
	}
	if claims.count() != 0 {
		t.Fatal("Prepare must not register the result claim")
	}
	rec, ok, err := role.journal.load(req.Envelope.StatementID.Flat())
	if err != nil || !ok || rec.Lifecycle != LifecycleUnsafeWritten || rec.RC == nil || rec.Result == nil {
		t.Fatalf("journal after prepare: ok=%v err=%v rec=%+v", ok, err, rec)
	}
}

func TestPrepareLocalStatement_IdempotentReplayAtUnsafeWritten(t *testing.T) {
	ctx := context.Background()
	conn := requireCH(t)
	schema := intakeSchema()
	cfg := testConfigS(t)
	cfg.Tables = []payloadexec.TableSchema{schema}
	cfg.SchemaRoot = payloadexec.SchemaRoot(cfg.NetworkID, cfg.Tables)
	role, _ := newIntakeHarness(t, conn, cfg)
	createIntakeTable(t, conn, role, schema)

	payload := nativePayload(t, pv{"p0", 1})
	req := stagedRequest(payload)
	first, err := role.PrepareLocalStatement(ctx, req, payload)
	if err != nil {
		t.Fatalf("first: %v", err)
	}
	partsBefore := countActiveParts(t, conn, role, schema)
	second, err := role.PrepareLocalStatement(ctx, req, payload)
	if err != nil {
		t.Fatalf("second: %v", err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("replay must return the stored result verbatim:\n%+v\n%+v", first, second)
	}
	if got := countActiveParts(t, conn, role, schema); got != partsBefore {
		t.Fatalf("replay must not write again: parts %d -> %d", partsBefore, got)
	}
}

func TestPrepareLocalStatement_CachedReplayRevalidatesCurrentSchema(t *testing.T) {
	schema := intakeSchema()
	cfg := testConfigS(t)
	cfg.Tables = []payloadexec.TableSchema{schema}
	cfg.SchemaRoot = payloadexec.SchemaRoot(cfg.NetworkID, cfg.Tables)
	role, _ := newIntakeHarness(t, nil, cfg)

	payload := []byte("cached payload bytes")
	req := stagedRequest(payload)
	result := PreparedLocalResult{
		StatementID:     req.Envelope.StatementID.Flat(),
		PayloadEncoding: req.PayloadEncoding,
		Revision:        req.Revision,
		Lifecycle:       LifecycleUnsafeWritten,
	}
	rc := arbiter.RCRecord{StatementID: req.Envelope.StatementID}
	rec := intakeRecord{
		StatementID:     req.Envelope.StatementID.Flat(),
		Lifecycle:       LifecyclePreparing,
		Envelope:        req.Envelope,
		PayloadEncoding: req.PayloadEncoding,
		Revision:        req.Revision,
	}
	if err := role.journal.save(rec); err != nil {
		t.Fatalf("seed preparing record: %v", err)
	}
	rec.Lifecycle = LifecycleUnsafeWritten
	rec.Result = &result
	rec.RC = &rc
	if err := role.journal.save(rec); err != nil {
		t.Fatalf("seed cached result: %v", err)
	}

	changed := schema
	changed.Columns = append([]lthash.Column(nil), schema.Columns...)
	changed.Columns[1].Type = "UInt32"
	restartedCfg := cfg
	restartedCfg.Tables = []payloadexec.TableSchema{changed}
	restartedCfg.SchemaRoot = payloadexec.SchemaRoot(restartedCfg.NetworkID, restartedCfg.Tables)
	restartedRole, _ := newIntakeHarness(t, nil, restartedCfg)

	if _, err := restartedRole.PrepareLocalStatement(context.Background(), req, payload); !errors.Is(err, ErrSchemaHashMismatch) {
		t.Fatalf("cached replay under a changed schema must reject with ErrSchemaHashMismatch, got %v", err)
	}
}

func TestPrepareLocalStatement_IdempotentReplayAtRCBound(t *testing.T) {
	ctx := context.Background()
	conn := requireCH(t)
	schema := intakeSchema()
	cfg := testConfigS(t)
	cfg.Tables = []payloadexec.TableSchema{schema}
	cfg.SchemaRoot = payloadexec.SchemaRoot(cfg.NetworkID, cfg.Tables)
	role, claims := newIntakeHarness(t, conn, cfg)
	createIntakeTable(t, conn, role, schema)

	payload := nativePayload(t, pv{"p0", 1})
	req := stagedRequest(payload)
	prepared, err := role.PrepareLocalStatement(ctx, req, payload)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if _, err := role.RegisterPreparedClaim(ctx, prepared.StatementID); err != nil {
		t.Fatalf("register: %v", err)
	}
	rec, _, _ := role.journal.load(prepared.StatementID)
	partsBefore := countActiveParts(t, conn, role, schema)

	replayed, err := role.PrepareLocalStatement(ctx, req, payload)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if rec.Result == nil || !reflect.DeepEqual(*rec.Result, replayed) {
		t.Fatalf("RCBound replay must return the durable result:\n%+v\n%+v", rec.Result, replayed)
	}
	if got := countActiveParts(t, conn, role, schema); got != partsBefore {
		t.Fatalf("RCBound replay must not write again: parts %d -> %d", partsBefore, got)
	}
	if claims.count() != 1 {
		t.Fatalf("Prepare replay must not register another claim, got %d calls", claims.count())
	}
}

func TestPrepareLocalStatement_ReplayAtPreparingConverges(t *testing.T) {
	ctx := context.Background()
	conn := requireCH(t)
	schema := intakeSchema()
	cfg := testConfigS(t)
	cfg.Tables = []payloadexec.TableSchema{schema}
	cfg.SchemaRoot = payloadexec.SchemaRoot(cfg.NetworkID, cfg.Tables)
	role, _ := newIntakeHarness(t, conn, cfg)
	createIntakeTable(t, conn, role, schema)

	payload := nativePayload(t, pv{"p0", 1})
	req := stagedRequest(payload)
	first, err := role.PrepareLocalStatement(ctx, req, payload)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	rewindToPreparing(t, role, first.StatementID)
	partsBefore := countActiveParts(t, conn, role, schema)

	repaired, err := role.PrepareLocalStatement(ctx, req, payload)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if !reflect.DeepEqual(canonicalPrepared(first), canonicalPrepared(repaired)) {
		t.Fatalf("Preparing replay must repair the durable result:\n%+v\n%+v", first, repaired)
	}
	if got := countActiveParts(t, conn, role, schema); got != partsBefore {
		t.Fatalf("Preparing replay must not write again: parts %d -> %d", partsBefore, got)
	}
}

func TestPrepareLocalStatement_ReplayAtAbortPendingCleansThenRetries(t *testing.T) {
	ctx := context.Background()
	conn := requireCH(t)
	schema := intakeSchema()
	cfg := testConfigS(t)
	cfg.Tables = []payloadexec.TableSchema{schema}
	cfg.SchemaRoot = payloadexec.SchemaRoot(cfg.NetworkID, cfg.Tables)
	role, _ := newIntakeHarness(t, conn, cfg)
	createIntakeTable(t, conn, role, schema)

	payload := nativePayload(t, pv{"p0", 1})
	req := stagedRequest(payload)
	first, err := role.PrepareLocalStatement(ctx, req, payload)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	rec, _, _ := role.journal.load(first.StatementID)
	rec.Lifecycle = LifecycleAbortPending
	rec.Abort = &intakeAbort{PartNames: partNames(first.CandidateParts), Reason: "crash before abort"}
	overwriteIntakeRecordForTest(t, role.journal, rec)

	retried, err := role.PrepareLocalStatement(ctx, req, payload)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if retried.Lifecycle != LifecycleUnsafeWritten || len(retried.CandidateParts) == 0 {
		t.Fatalf("AbortPending replay must clean then prepare again: %+v", retried)
	}
	stored, _, _ := role.journal.load(first.StatementID)
	if stored.Lifecycle != LifecycleUnsafeWritten || stored.Abort != nil {
		t.Fatalf("fresh retry must replace the cleaned journal record: %+v", stored)
	}
}

func TestPrepareLocalStatement_TerminalValidation(t *testing.T) {
	ctx := context.Background()
	conn := requireCH(t)
	schema := intakeSchema()
	cfg := testConfigS(t)
	cfg.Tables = []payloadexec.TableSchema{schema}
	cfg.SchemaRoot = payloadexec.SchemaRoot(cfg.NetworkID, cfg.Tables)
	role, _ := newIntakeHarness(t, conn, cfg)

	payload := nativePayload(t, pv{"p0", 1})
	req := stagedRequest(payload)
	req.PayloadEncoding = "csv-with-names-v1"
	if _, err := role.PrepareLocalStatement(ctx, req, payload); !errors.Is(err, ErrPayloadMismatch) {
		t.Fatalf("want ErrPayloadMismatch, got %v", err)
	}

	req = stagedRequest(payload)
	req.Revision = 0
	if _, err := role.PrepareLocalStatement(ctx, req, payload); err == nil || !strings.Contains(err.Error(), "revision") {
		t.Fatalf("want revision error, got %v", err)
	}

	req = stagedRequest(payload)
	if _, err := role.PrepareLocalStatement(ctx, req, nativePayload(t, pv{"p0", 999})); !errors.Is(err, ErrPayloadMismatch) {
		t.Fatalf("want ErrPayloadMismatch, got %v", err)
	}

	if _, ok, _ := role.journal.load(req.Envelope.StatementID.Flat()); ok {
		t.Fatal("terminal validation must not create a journal record")
	}
}

func TestPrepareLocalStatement_RejectsRequestEnvelopeBindingMismatchBeforeWrite(t *testing.T) {
	ctx := context.Background()
	conn := requireCH(t)
	schema := intakeSchema()
	cfg := testConfigS(t)
	cfg.Tables = []payloadexec.TableSchema{schema}
	cfg.SchemaRoot = payloadexec.SchemaRoot(cfg.NetworkID, cfg.Tables)
	payload := nativePayload(t, pv{"p0", 1})
	tests := []struct {
		name   string
		mutate func(*PrepareRequest)
	}{
		{
			name: "payload format",
			mutate: func(req *PrepareRequest) {
				req.Envelope.PayloadFormat = "csv-with-names-v1"
			},
		},
		{
			name: "request encoding",
			mutate: func(req *PrepareRequest) {
				req.PayloadEncoding = "csv-with-names-v1"
			},
		},
		{
			name: "client revision",
			mutate: func(req *PrepareRequest) {
				req.Envelope.ClientRevision++
			},
		},
		{
			name: "negative request revision",
			mutate: func(req *PrepareRequest) {
				req.Revision = -1
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			role, _ := newIntakeHarness(t, conn, cfg)
			createIntakeTable(t, conn, role, schema)
			req := stagedRequest(payload)
			tc.mutate(&req)
			before := countActiveParts(t, conn, role, schema)
			_, err := role.PrepareLocalStatement(ctx, req, payload)
			if err == nil || (!errors.Is(err, ErrPayloadMismatch) && !errors.Is(err, ErrEncodingNotSupported)) {
				t.Fatalf("binding mismatch must be rejected, got %v", err)
			}
			if after := countActiveParts(t, conn, role, schema); after != before {
				t.Fatalf("binding mismatch must not write unsafe parts: before=%d after=%d", before, after)
			}
			if _, ok, loadErr := role.journal.load(req.Envelope.StatementID.Flat()); loadErr != nil || ok {
				t.Fatalf("binding mismatch must not create a journal record: ok=%v err=%v", ok, loadErr)
			}
		})
	}
}

func TestPrepareLocalStatement_RejectsCSVEncoding(t *testing.T) {
	ctx := context.Background()
	conn := requireCH(t)
	cfg := testConfigS(t)
	cfg.Tables = []payloadexec.TableSchema{intakeSchema()}
	cfg.SchemaRoot = payloadexec.SchemaRoot(cfg.NetworkID, cfg.Tables)
	role, _ := newIntakeHarness(t, conn, cfg)
	payload := nativePayload(t, pv{"p0", 1})
	req := stagedRequest(payload)
	req.Envelope.PayloadFormat = "csv-with-names-v1"
	req.PayloadEncoding = "csv-with-names-v1"
	_, err := role.PrepareLocalStatement(ctx, req, payload)
	if !errors.Is(err, ErrEncodingNotSupported) {
		t.Fatalf("signed CSV encoding must be rejected with ErrEncodingNotSupported, got %v", err)
	}
}

func TestPrepareLocalStatement_RejectsSchemaHashMismatchBeforeDecode(t *testing.T) {
	ctx := context.Background()
	conn := requireCH(t)
	schema := intakeSchema()
	cfg := testConfigS(t)
	cfg.Tables = []payloadexec.TableSchema{schema}
	cfg.SchemaRoot = payloadexec.SchemaRoot(cfg.NetworkID, cfg.Tables)
	role, _ := newIntakeHarness(t, conn, cfg)
	createIntakeTable(t, conn, role, schema)
	payload := nativePayload(t, pv{"p0", 1})
	req := stagedRequest(payload)
	req.Envelope.SchemaHash = "0x" + strings.Repeat("ee", 32)
	before := countActiveParts(t, conn, role, schema)
	_, err := role.PrepareLocalStatement(ctx, req, payload)
	if !errors.Is(err, ErrSchemaHashMismatch) {
		t.Fatalf("schema hash mismatch must be terminal, got %v", err)
	}
	if after := countActiveParts(t, conn, role, schema); after != before {
		t.Fatalf("schema hash mismatch must not write unsafe parts: before=%d after=%d", before, after)
	}
}

func TestPrepareLocalStatementRefusesInvalidNonceBeforeWrite(t *testing.T) {
	role, _ := newIntakeHarness(t, nil, testConfigS(t))
	req := stagedRequest([]byte("payload"))
	req.Envelope.StatementID.ClientNonce = "a:b"
	if _, err := role.PrepareLocalStatement(context.Background(), req, []byte("payload")); !errors.Is(err, ErrPayloadMismatchPreWrite) {
		t.Fatalf("invalid nonce error = %v", err)
	}
}

func TestLegacyPrepareNonceRequiresExactRecoveryEnvelope(t *testing.T) {
	req := stagedRequest([]byte("legacy"))
	req.Envelope.StatementID.ClientNonce = "old nonce"
	if req.validPrepareNonce() {
		t.Fatal("new request accepted a legacy nonce")
	}
	original := req.Envelope
	req.sequencedLegacy = &original
	if !req.validPrepareNonce() {
		t.Fatal("confirmed legacy preparation refused")
	}
	req.Envelope.SQL += " "
	if req.validPrepareNonce() {
		t.Fatal("changed request reused recovery authorization")
	}
}
