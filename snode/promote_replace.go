package snode

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/housegate/housegate/pkg/replay/payloadexec"

	"github.com/sentioxyz/arbiter-core"
	"github.com/sentioxyz/arbiter-core/dataplane/chparts"
	"github.com/sentioxyz/arbiter-core/dataplane/ddl"
)

// ErrPromoteTableMissing means the protocol-owned hg_promote table does not
// exist. Spec L D5 moved it into EnsureProtocolTables, so its absence is a
// startup-detectable condition rather than a first-promotion surprise; the
// promotion path no longer creates it, because an ad-hoc CREATE would bypass
// the pinned DDL and its drift detection.
var ErrPromoteTableMissing = errors.New("snode: hg_promote table is missing; run the role with a create-capable schema source so EnsureProtocolTables can build it")

func (r *Role) buildAndReplace(ctx context.Context, cmd arbiter.PromoteSafePartition) (string, safePartMappings, error) {
	if r.d.Conn == nil {
		return "", safePartMappings{}, fmt.Errorf("snode: clickhouse connection is required")
	}
	sch, err := r.schemaFor(cmd.TableID)
	if err != nil {
		return "", safePartMappings{}, err
	}
	table := CHTableName(cmd.TableID)
	safe := ddl.QualifiedName(r.cfg.SafeDatabase, table)
	promote := ddl.QualifiedName(r.cfg.PromoteDatabase, table)
	partition, err := quotePartition(sch, cmd.PartitionID)
	if err != nil {
		return "", safePartMappings{}, err
	}
	if err := refuseDuplicateCandidates(cmd); err != nil {
		return "", safePartMappings{}, err
	}
	if err := r.auditBeforeShadow(ctx, cmd, sch, table); err != nil {
		return "", safePartMappings{}, err
	}
	if err := r.prepareShadow(ctx, cmd, sch, table, safe, promote, partition); err != nil {
		return "", safePartMappings{}, err
	}
	safeBefore, err := activeParts(ctx, r.d.Conn, r.cfg.SafeDatabase, table)
	if err != nil {
		return "", safePartMappings{}, err
	}
	if err := r.attachCandidateParts(ctx, cmd, sch, table, promote, partition); err != nil {
		return "", safePartMappings{}, err
	}
	// Shadow closure gate (§8.2 / spec §5b): the shadow must hold EXACTLY
	// base + candidates before it is published. Re-scan the shadow's target
	// partition and assert its physical content root equals base ⊕ candidates.
	// This is the safety boundary that makes the attach mechanism irrelevant:
	// if the whole-partition ATTACH fallback pulled in a stray unverified part
	// that a concurrent source write raced into the unsafe partition, the
	// shadow root diverges and we reject BEFORE the atomic REPLACE, so an
	// unverified part can never reach hg_safe. The failure propagates (no ack);
	// the orchestrator resends, and on retry the now-visible extra part makes
	// candidatesCoverUnsafePartition false, so the subset path attaches the
	// partition and drops every non-candidate part — the gate then passes
	// (self-healing).
	post, err := lthashCombineHexAll(cmd.BasePartitionRoot, candidateHashes(cmd))
	if err != nil {
		return "", safePartMappings{}, err
	}
	shadowRoot, shadowParts, err := r.partitionContentScan(ctx, r.cfg.PromoteDatabase, table, sch, cmd.PartitionID)
	if err != nil {
		return "", safePartMappings{}, err
	}
	if shadowRoot != post {
		_ = r.dropPartitionIfPresent(ctx, r.cfg.PromoteDatabase, table, sch, cmd.PartitionID, partition)
		return "", safePartMappings{}, shadowClosureMismatch(shadowRoot, post, partsInLogicalPartition(safeBefore, sch, cmd.PartitionID), cmd)
	}
	// REPLACE copies the shadow parts one to one, and safeMappings refuses a
	// safe partition with two parts of equal row LtHash. Refuse it here, before
	// the intent is journaled and REPLACE publishes duplicated rows. With
	// duplicate candidates already refused, this catches a candidate whose
	// content is already a base part (and a base that already holds a
	// duplicate, which safeMappings would refuse after REPLACE as well).
	if err := duplicateShadowPartHash(cmd, shadowParts); err != nil {
		_ = r.dropPartitionIfPresent(ctx, r.cfg.PromoteDatabase, table, sch, cmd.PartitionID, partition)
		return "", safePartMappings{}, err
	}
	safeBefore = partsWithRows(partsInLogicalPartition(safeBefore, sch, cmd.PartitionID))
	intent := promotionIntentFor(cmd, post, safeBefore)
	if err := r.state.BeginPromotion(partitionKey{Table: cmd.TableID, Partition: cmd.PartitionID}, intent); err != nil {
		return "", safePartMappings{}, fmt.Errorf("journal promotion intent: %w", err)
	}
	if err := r.publishShadow(ctx, sch, table, safe, promote, cmd.PartitionID, partition, shadowParts); err != nil {
		return "", safePartMappings{}, err
	}
	if err := r.dropPartitionIfPresent(ctx, r.cfg.PromoteDatabase, table, sch, cmd.PartitionID, partition); err != nil {
		return "", safePartMappings{}, err
	}
	mappings, err := r.safeMappings(ctx, table, sch, cmd, post)
	if err != nil {
		return "", safePartMappings{}, err
	}
	return post, mappings, nil
}

// reconcilePromotionIntent resolves the crash boundary around REPLACE. The
// current content root distinguishes "intent persisted, REPLACE not run" from
// "REPLACE visible, final ACK state not persisted" even when a content-neutral
// part rewrite changed the base inventory. In the latter case the persisted
// complete current partition derives mappings without publishing candidates twice.
func (r *Role) reconcilePromotionIntent(ctx context.Context, cmd arbiter.PromoteSafePartition, intent promotionIntent) (string, safePartMappings, bool, error) {
	post, err := lthashCombineHexAll(cmd.BasePartitionRoot, candidateHashes(cmd))
	if err != nil {
		return "", safePartMappings{}, false, err
	}
	if !promotionIntentMatchesCommand(intent, cmd, post) {
		return "", safePartMappings{}, false, fmt.Errorf("unresolved promotion intent seq %d does not match command seq %d", intent.PromotionSeq, cmd.PromotionSeq)
	}
	sch, err := r.schemaFor(cmd.TableID)
	if err != nil {
		return "", safePartMappings{}, false, err
	}
	table := CHTableName(cmd.TableID)
	partition, err := quotePartition(sch, cmd.PartitionID)
	if err != nil {
		return "", safePartMappings{}, false, err
	}
	currentRoot, err := r.partitionContentRoot(ctx, r.cfg.SafeDatabase, table, sch, cmd.PartitionID)
	if err != nil {
		return "", safePartMappings{}, false, err
	}
	baseRoot, err := lthashCombineHexAll(cmd.BasePartitionRoot, nil)
	if err != nil {
		return "", safePartMappings{}, false, err
	}
	if currentRoot == baseRoot {
		return "", safePartMappings{}, false, nil
	}
	if currentRoot != post {
		return "", safePartMappings{}, false, fmt.Errorf("safe partition after unresolved promotion has root %s, expected base %s or post %s", currentRoot, baseRoot, post)
	}
	if err := r.dropPartitionIfPresent(ctx, r.cfg.PromoteDatabase, table, sch, cmd.PartitionID, partition); err != nil {
		return "", safePartMappings{}, false, err
	}
	mappings, err := r.safeMappings(ctx, table, sch, cmd, post)
	if err != nil {
		return "", safePartMappings{}, false, err
	}
	return post, mappings, true, nil
}

func promotionIntentFor(cmd arbiter.PromoteSafePartition, post string, safeBefore []partInfo) promotionIntent {
	unsafeNames := make([]string, 0, len(cmd.CandidateParts))
	for _, cp := range cmd.CandidateParts {
		unsafeNames = append(unsafeNames, cp.PartName)
	}
	before := make([]promotionSafePart, 0, len(safeBefore))
	for _, p := range safeBefore {
		before = append(before, promotionSafePart{
			Name: p.Name, PartitionID: p.PartitionID,
			PartitionValue: p.PartitionValue, PhysHash: p.PhysHash,
		})
	}
	return promotionIntent{
		PromotionSeq:        cmd.PromotionSeq,
		BasePartitionRoot:   cmd.BasePartitionRoot,
		PostPartitionRoot:   post,
		BaseSafeSnapshotID:  cmd.BaseSafeSnapshotID,
		CandidatePartHashes: candidateHashes(cmd),
		UnsafePartNames:     unsafeNames,
		SafePartsBefore:     before,
	}
}

func promotionIntentMatchesCommand(intent promotionIntent, cmd arbiter.PromoteSafePartition, post string) bool {
	if intent.PromotionSeq != cmd.PromotionSeq ||
		intent.BasePartitionRoot != cmd.BasePartitionRoot ||
		intent.PostPartitionRoot != post ||
		intent.BaseSafeSnapshotID != cmd.BaseSafeSnapshotID ||
		!slices.Equal(intent.CandidatePartHashes, candidateHashes(cmd)) {
		return false
	}
	names := make([]string, 0, len(cmd.CandidateParts))
	for _, cp := range cmd.CandidateParts {
		names = append(names, cp.PartName)
	}
	return slices.Equal(intent.UnsafePartNames, names)
}

func partsInLogicalPartition(parts []partInfo, sch payloadexec.TableSchema, partitionID string) []partInfo {
	return chparts.PartsInLogicalPartition(parts, sch, partitionID)
}

func samePromotionSafeParts(before []promotionSafePart, current []partInfo) bool {
	if len(before) != len(current) {
		return false
	}
	for i := range before {
		if before[i].Name != current[i].Name || before[i].PhysHash != current[i].PhysHash {
			return false
		}
	}
	return true
}

// partitionContentRoot sums the row-LtHash of every active part in one logical
// partition of db.table, giving the partition's physical content commitment.
// It uses the same chexec.ScanParts row derivation as the executor, so the
// value is comparable to base ⊕ candidate hashes by construction.
func (r *Role) partitionContentRoot(ctx context.Context, db, table string, sch payloadexec.TableSchema, partitionID string) (string, error) {
	root, _, err := r.partitionContentScan(ctx, db, table, sch, partitionID)
	return root, err
}

// partitionContentScan is partitionContentRoot that also returns each scanned
// part with its canonical row LtHash (chparts.PartitionContentScan).
func (r *Role) partitionContentScan(ctx context.Context, db, table string, sch payloadexec.TableSchema, partitionID string) (string, []shadowPart, error) {
	root, scans, err := chparts.PartitionContentScan(ctx, r.d.Conn, db, table, sch, partitionID)
	if err != nil {
		return "", nil, err
	}
	if scans == nil {
		return root, nil, nil
	}
	out := make([]shadowPart, 0, len(scans))
	for _, s := range scans {
		out = append(out, shadowPart{Name: s.Name, RowLtHash: s.RowLtHash})
	}
	return root, out, nil
}

// refuseDuplicateCandidates refuses, before any ClickHouse statement, a
// command whose candidates are not each a valid, distinct row LtHash. Honest
// operation never produces one: every part's rows carry _hg_row_ids unique to
// (statement, ordinal), and intake convergence requires each derived row id
// exactly once across a statement's parts. Two equal candidate hashes would
// publish the same rows twice and, after REPLACE, fail safeMappings with the
// intent journaled. Refusing first keeps hg_safe untouched; the redelivered
// command stays refused.
func refuseDuplicateCandidates(cmd arbiter.PromoteSafePartition) error {
	want, err := candidateMultiset(cmd)
	if err != nil {
		return fmt.Errorf("promotion %d of %s/%s: %w", cmd.PromotionSeq, cmd.TableID, cmd.PartitionID, err)
	}
	for _, cp := range cmd.CandidateParts {
		h, _ := parseAccumulatorHex(cp.PartRowLtHash)
		if want[accumulatorHex(h)] > 1 {
			return fmt.Errorf("promotion %d of %s/%s: duplicate candidate part_row_lthash %s (part %s): the promoted partition would hold the same rows twice",
				cmd.PromotionSeq, cmd.TableID, cmd.PartitionID, abbreviateRoot(cp.PartRowLtHash), cp.PartName)
		}
	}
	return nil
}

// duplicateShadowPartHash refuses a shadow in which two parts have the same
// row LtHash, i.e. the published partition would hold the same rows twice.
// publishShadow makes the shadow partition the safe partition. It is REPLACE
// PARTITION whenever the shadow holds a part with rows. A shadow without one is
// published by dropping the safe partition instead: ClickHouse 26.6 and later
// refuse REPLACE PARTITION from a source with no parts in the partition (code
// 36, allow_replace_partition_from_empty_source), where 25.8 and 26.3 cleared
// the destination. The shadow closure gate makes such a shadow unreachable
// today (the arbiter refuses a promotion without candidates and every
// candidate holds rows, so base ⊕ candidates is never the empty root), and
// this keeps the outcome the same on every server version if that changes.
func (r *Role) publishShadow(ctx context.Context, sch payloadexec.TableSchema, table, safe, promote, partitionID, partition string, shadow []shadowPart) error {
	if len(shadow) == 0 {
		return r.dropPartitionIfPresent(ctx, r.cfg.SafeDatabase, table, sch, partitionID, partition)
	}
	return r.exec(ctx, fmt.Sprintf("ALTER TABLE %s REPLACE PARTITION %s FROM %s", safe, partition, promote))
}

func duplicateShadowPartHash(cmd arbiter.PromoteSafePartition, parts []shadowPart) error {
	seen := make(map[string]string, len(parts))
	for _, p := range parts {
		if other, dup := seen[p.RowLtHash]; dup {
			return fmt.Errorf("promotion %d of %s/%s: duplicate part row LtHash %s in shadow parts %s and %s: the promoted partition would hold the same rows twice (a candidate already in the safe base, or a duplicate already in it)",
				cmd.PromotionSeq, cmd.TableID, cmd.PartitionID, abbreviateRoot(p.RowLtHash), other, p.Name)
		}
		seen[p.RowLtHash] = p.Name
	}
	return nil
}

func (r *Role) prepareShadow(ctx context.Context, cmd arbiter.PromoteSafePartition, sch payloadexec.TableSchema, table, safe, promote, partition string) error {
	var exists uint64
	if err := r.d.Conn.QueryRow(ctx,
		"SELECT count() FROM system.tables WHERE database = ? AND name = ?", r.cfg.PromoteDatabase, table,
	).Scan(&exists); err != nil {
		return fmt.Errorf("snode: check %s: %w", promote, err)
	}
	if exists == 0 {
		return fmt.Errorf("%w: %s", ErrPromoteTableMissing, promote)
	}
	if err := r.dropPartitionIfPresent(ctx, r.cfg.PromoteDatabase, table, sch, cmd.PartitionID, partition); err != nil {
		return err
	}
	if cmd.BasePartitionRoot == "" {
		return nil
	}
	return r.exec(ctx, fmt.Sprintf("ALTER TABLE %s ATTACH PARTITION %s FROM %s", promote, partition, safe))
}

// attachCandidateParts adds the candidates to the shadow through ClickHouse
// statements only. When the candidates are exactly the active parts of the
// hg_unsafe partition it attaches the whole partition; otherwise the candidates
// are a strict subset and attachCandidateSubset attaches the partition and
// drops every part that is not a candidate.
func (r *Role) attachCandidateParts(ctx context.Context, cmd arbiter.PromoteSafePartition, sch payloadexec.TableSchema, table, promote, partitionSQL string) error {
	unsafe := ddl.QualifiedName(r.cfg.UnsafeDatabase, table)
	if ok, err := r.candidatesCoverUnsafePartition(ctx, cmd, sch, table); err != nil {
		return err
	} else if ok {
		return r.exec(ctx, fmt.Sprintf("ALTER TABLE %s ATTACH PARTITION %s FROM %s", promote, partitionSQL, unsafe))
	}
	return r.attachCandidateSubset(ctx, cmd, sch, table, promote, unsafe, partitionSQL)
}

func (r *Role) candidatesCoverUnsafePartition(ctx context.Context, cmd arbiter.PromoteSafePartition, sch payloadexec.TableSchema, table string) (bool, error) {
	parts, err := activeParts(ctx, r.d.Conn, r.cfg.UnsafeDatabase, table)
	if err != nil {
		return false, err
	}
	candidates := make(map[string]bool, len(cmd.CandidateParts))
	for _, cp := range cmd.CandidateParts {
		if cp.PartName == "" {
			return false, fmt.Errorf("candidate part for %s/%s has empty part_name", cp.TableID, cp.PartitionID)
		}
		candidates[cp.PartName] = true
	}
	var partitionParts int
	for _, p := range parts {
		if logicalPartitionID(sch, p) != cmd.PartitionID {
			continue
		}
		partitionParts++
		if !candidates[p.Name] {
			return false, nil
		}
	}
	return partitionParts == len(candidates), nil
}

// shadowClosureMismatch describes a failed shadow closure gate with what an
// operator needs to find the divergent side: the safe parts that entered the
// shadow and the claimed candidates. A safe part the base root does not account
// for (for example one a ClickHouse restart reactivated after an earlier
// REPLACE PARTITION) shows up here by name; compare the list with the base
// safe manifest's active parts. Roots are abbreviated: they are 2048-byte
// accumulators.
func shadowClosureMismatch(shadowRoot, post string, safeBefore []partInfo, cmd arbiter.PromoteSafePartition) error {
	safe := make([]string, 0, len(safeBefore))
	for _, p := range safeBefore {
		safe = append(safe, fmt.Sprintf("%s(rows=%d)", p.Name, p.Rows))
	}
	candidates := make([]string, 0, len(cmd.CandidateParts))
	for _, p := range cmd.CandidateParts {
		candidates = append(candidates, p.PartName)
	}
	return fmt.Errorf("shadow closure mismatch for %s/%s promotion %d: promote partition root %s != base+candidates %s (unverified or missing part in shadow); safe parts before promotion [%s], candidate parts [%s]",
		cmd.TableID, cmd.PartitionID, cmd.PromotionSeq, abbreviateRoot(shadowRoot), abbreviateRoot(post),
		strings.Join(safe, ", "), strings.Join(candidates, ", "))
}

func abbreviateRoot(root string) string {
	if len(root) <= 26 {
		return root
	}
	return root[:18] + "…" + root[len(root)-8:]
}
