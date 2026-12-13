// Package arbiter defines the frozen P0 interface seams and canonical
// command/coordinate types of the Sentio Arbiter (design §3.4). It stays
// dependency-light so every subpackage (fsm, accumulator, orchestrator,
// raftnode, server, authority) can import it without cycles.
package arbiter

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
)

// StatementCoord is the statement_id uniqueness coordinate: one statement per
// (account, lane, client_seq); client_nonce is NOT part of the key (§6.1).
// Lane is empty for the legacy default lane.
type StatementCoord struct {
	Account   string `json:"account"`
	Lane      string `json:"lane,omitempty"`
	ClientSeq uint64 `json:"client_seq"`
}

// Subject is the accumulator key of the coordinate (housegate spec 2026-10-09
// D12): the account for the legacy lane, "<account>:<lane>" for a client lane.
// A legacy account is 0x + hex and never contains ':', so the two forms never
// collide.
func (c StatementCoord) Subject() string {
	if c.Lane == "" {
		return c.Account
	}
	return c.Account + ":" + c.Lane
}

// TablePartition addresses one partition of one logical table.
type TablePartition struct {
	TableID     string `json:"table_id"`
	PartitionID string `json:"partition_id"`
}

// StatementIDString renders the canonical flat statement_id used by the
// replay projection (pkg/replay.Statement.StatementID), RCRecord linkage,
// and _hg_row_id derivation: "<lowercase account>:<decimal seq>:<nonce>".
// The accumulator's binary leaf encoding is frozen separately (P0b plan);
// this string form is the cross-component linking id.
func StatementIDString(clientAccount string, clientSeq uint64, clientNonce string) string {
	return strings.ToLower(clientAccount) + ":" + strconv.FormatUint(clientSeq, 10) + ":" + clientNonce
}

// ClientLaneHexLen is the length of a client lane id: 8 random bytes in hex.
const ClientLaneHexLen = 16

// ValidClientNonce checks the wire grammar before constructing a flat ID.
// A colon would let a legacy nonce absorb a lane and shift the signed fields.
func ValidClientNonce(nonce string) bool {
	if len(nonce) == 0 || len(nonce) > 128 {
		return false
	}
	for i := 0; i < len(nonce); i++ {
		if nonce[i] < 0x21 || nonce[i] > 0x7e || nonce[i] == ':' {
			return false
		}
	}
	return true
}

// ValidClientLane reports whether lane is exactly 16 lowercase hex characters.
func ValidClientLane(lane string) bool {
	if len(lane) != ClientLaneHexLen {
		return false
	}
	for i := 0; i < len(lane); i++ {
		c := lane[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// StatementIDStringWithLane renders the canonical flat statement_id. An empty
// lane renders the legacy three-segment form byte-identically, so every
// historical _hg_row_id, partition root and state root is unchanged.
func StatementIDStringWithLane(clientAccount, clientLane string, clientSeq uint64, clientNonce string) string {
	if clientLane == "" {
		return StatementIDString(clientAccount, clientSeq, clientNonce)
	}
	return strings.ToLower(clientAccount) + ":" + clientLane + ":" + strconv.FormatUint(clientSeq, 10) + ":" + clientNonce
}

// PartRef identifies a verified part by content commitment (design §8.1).
// JSON tags mirror the arbiter-proto PartRef field names: these structs are
// the CANONICAL SIGNING FORM — authority JWS payloads hash them through
// replay.CanonicalDigest, never re-encoded proto bytes (§4.3).
type PartRef struct {
	TableID       string `json:"table_id"`
	PartitionID   string `json:"partition_id"`
	PartRowLtHash string `json:"part_row_lthash"`
	PartName      string `json:"part_name,omitempty"`
}

// PromoteSafePartition is the canonical signing form of the promotion
// command (design §8.1); wire form is pb.PromoteSafePartition.
type PromoteSafePartition struct {
	TableID            string    `json:"table_id"`
	PartitionID        string    `json:"partition_id"`
	PromotionSeq       uint64    `json:"promotion_seq"`
	BaseSafeSnapshotID string    `json:"base_safe_snapshot_id"`
	BasePartitionRoot  string    `json:"base_partition_root"`
	CandidateParts     []PartRef `json:"candidate_parts"`
}

// UnsafeCleanup is the canonical signing form of the promoted-unsafe-part
// cleanup command (design §8.5); wire form is pb.UnsafeCleanup.
type UnsafeCleanup struct {
	TableID      string    `json:"table_id"`
	PartitionID  string    `json:"partition_id"`
	PromotionSeq uint64    `json:"promotion_seq"`
	Parts        []PartRef `json:"parts"`
	// RejectedBlockSeq is non-zero only for a rejected-part cleanup (housegate
	// spec 2026-10-10 §7.5, plan S2-A clarification C4): PromotionSeq is then
	// 0 and Parts are candidate parts of block RejectedBlockSeq's Rejected
	// statements that were never promoted. Zero (omitted) keeps every
	// promotion cleanup's cmd_hash byte-identical.
	RejectedBlockSeq uint64 `json:"rejected_block_seq,omitempty"`
}

// ---- Canonical Go mirror types (P1a, design §3) ----
//
// JSON tags are byte-equal to the arbiter-proto field names and are pinned
// by conformance/arbiter_wire_test.go. These structs are the canonical
// forms: FSM state, canonical hashing (via replay.CanonicalDigest), and
// authority signing all use them; proto is transport only (§4.3).

// StatementKind mirrors pb.StatementKind. v1 admits INSERT only.
type StatementKind int32

const (
	StatementKindUnspecified StatementKind = 0
	StatementKindInsert      StatementKind = 1
)

// AdmissionCode mirrors pb.AdmissionCode (numbers pinned by conformance).
type AdmissionCode int32

const (
	AdmissionCodeUnspecified        AdmissionCode = 0
	AdmissionCodeAccepted           AdmissionCode = 1
	AdmissionCodeDuplicateClientSeq AdmissionCode = 2
	AdmissionCodeSchemaNotAllowed   AdmissionCode = 3
	AdmissionCodeKindNotAdmitted    AdmissionCode = 4
	AdmissionCodeInvalidSignature   AdmissionCode = 5
	AdmissionCodeInvalidProof       AdmissionCode = 6
	AdmissionCodeMalformed          AdmissionCode = 7
	// AdmissionCodeGapBudgetExceeded: the P0b K=64 open-range budget
	// (arbiter-proto v0.2.0 append).
	AdmissionCodeGapBudgetExceeded AdmissionCode = 8
	// AdmissionCodeLaneBudgetExceeded: a new client lane above client_lanes.max_lanes_per_account (arbiter-proto client-lane append).
	AdmissionCodeLaneBudgetExceeded AdmissionCode = 9
	// AdmissionCodeSourceUnavailable: the target's owner SNode is not registered and Active (housegate spec 2026-10-10 §6.4); nothing changed, retryable.
	AdmissionCodeSourceUnavailable AdmissionCode = 10
	// AdmissionCodeIndexerQuarantined: the target's owner SI indexer is quarantined (housegate spec 2026-10-10 §7.4); returned only after the tracks activation; nothing changed, the coordinate is unspent; not retryable until the indexer is released.
	AdmissionCodeIndexerQuarantined AdmissionCode = 11
	// AdmissionCodeVerifiersUnavailable: the eligible ring of the statement's group has fewer than three verifiers (housegate spec 2026-10-14 §7.3); returned only with stage3.owner_aware_selection on; nothing changed, the coordinate is unspent; retryable.
	AdmissionCodeVerifiersUnavailable AdmissionCode = 12
	// AdmissionCodeCopiesBackpressure: strict mode holds the table's cleanup at the copy floor above its uncleaned-parts bound (spec §9.3, plan S3-E1 K59); returned only with stage3.strict_copies on; nothing changed, the coordinate is unspent; retryable back-pressure.
	AdmissionCodeCopiesBackpressure AdmissionCode = 13
	// AdmissionCodeAccountBudgetExceeded: the statement would exceed the signer's or the network-wide budget of the committed account_budget parameter (AccountBudgetParams, arbiter#143); returned only while it is committed with Enforce set; nothing changed, the coordinate is unspent; retryable once the table-registry cursor has advanced.
	AdmissionCodeAccountBudgetExceeded AdmissionCode = 14
)

// NodeRole mirrors pb.NodeRole.
type NodeRole int32

const (
	NodeRoleUnspecified NodeRole = 0
	NodeRoleVerifier    NodeRole = 1
	NodeRoleSNode       NodeRole = 2
)

// StatementID is the structured client-assigned statement identity
// (uniqueness key = (client_account, client_lane, client_seq); nonce is
// entropy, §6.1). ClientLane is empty for the legacy default lane.
type StatementID struct {
	ClientAccount string `json:"client_account"`
	ClientSeq     uint64 `json:"client_seq"`
	ClientNonce   string `json:"client_nonce"`
	ClientLane    string `json:"client_lane,omitempty"`
}

// Flat renders the canonical flat statement_id string form.
func (id StatementID) Flat() string {
	return StatementIDStringWithLane(id.ClientAccount, id.ClientLane, id.ClientSeq, id.ClientNonce)
}

// Coord is the accumulator uniqueness coordinate (account normalized).
func (id StatementID) Coord() StatementCoord {
	return StatementCoord{Account: strings.ToLower(id.ClientAccount), Lane: id.ClientLane, ClientSeq: id.ClientSeq}
}

// StatementEnvelope is the canonical Go form of pb.StatementEnvelopeV2 (the
// V2 suffix is frozen on the wire only; the Go world drops it).
type StatementEnvelope struct {
	StatementID     StatementID   `json:"statement_id"`
	StatementKind   StatementKind `json:"statement_kind"`
	SQL             string        `json:"sql"`
	SQLHash         string        `json:"sql_hash"`
	SettingsHash    string        `json:"settings_hash,omitempty"`
	PayloadRef      string        `json:"payload_ref,omitempty"`
	PayloadHash     string        `json:"payload_hash,omitempty"`
	PayloadLength   uint64        `json:"payload_length,omitempty"`
	TargetTableID   string        `json:"target_table_id,omitempty"`
	UserJWS         string        `json:"user_jws"`
	EnvelopeVersion uint32        `json:"envelope_version"`
	NetworkID       string        `json:"network_id"`
	KeeperShardID   uint32        `json:"keeper_shard_id"`
	PayloadFormat   string        `json:"payload_format"`
	ClientRevision  uint32        `json:"client_revision"`
	SchemaHash      string        `json:"schema_hash"`
	RowIDProfileID  string        `json:"row_id_profile_id"`
}

// CandidatePart is one hg_unsafe part the source claims a statement
// produced; part_row_lthash is its identity everywhere downstream.
type CandidatePart struct {
	TableID       string `json:"table_id"`
	PartitionID   string `json:"partition_id"`
	PartName      string `json:"part_name,omitempty"`
	PartRowLtHash string `json:"part_row_lthash"`
	PartPhysHash  string `json:"part_phys_hash,omitempty"`
	RowCount      uint64 `json:"row_count,omitempty"`
	Bytes         uint64 `json:"bytes,omitempty"`
}

// PartitionLtHashSum is the source's claimed per-partition new-part LtHash
// sum — check 2's "claimed" side (§7.3).
type PartitionLtHashSum struct {
	TableID           string `json:"table_id"`
	PartitionID       string `json:"partition_id"`
	NewPartsLtHashSum string `json:"new_parts_lthash_sum"`
}

// RCRecord is the source's result claim (late-bindable by statement_id).
type RCRecord struct {
	StatementID          StatementID          `json:"statement_id"`
	SourceNode           string               `json:"source_node"`
	CandidateParts       []CandidatePart      `json:"candidate_parts"`
	SourceClaimRoot      string               `json:"source_claim_root"`
	PartitionNewPartSums []PartitionLtHashSum `json:"partition_new_part_sums"`
}

// PartScan is one scanned part's byte-side result (check 3).
type PartScan struct {
	TableID              string `json:"table_id"`
	PartitionID          string `json:"partition_id"`
	ClaimedPartRowLtHash string `json:"claimed_part_row_lthash"`
	ScannedPartRowLtHash string `json:"scanned_part_row_lthash"`
	LivePartName         string `json:"live_part_name,omitempty"`
}

// ByteSideScanBody is the canonical hash/sign form of a scan: the message
// minus its own hash and signature. scan_hash = CanonicalDigest(
// DomainByteSideScan, msg.Body()); signature = ed25519 over the scan_hash
// string bytes, hex — the ReplayAttestation convention.
type ByteSideScanBody struct {
	ReplicaID string     `json:"replica_id"`
	BlockSeq  uint64     `json:"block_seq"`
	Parts     []PartScan `json:"parts"`
}

// ByteSideScanMsg mirrors pb.ByteSideScanMsg.
type ByteSideScanMsg struct {
	ReplicaID string     `json:"replica_id"`
	BlockSeq  uint64     `json:"block_seq"`
	Parts     []PartScan `json:"parts"`
	ScanHash  string     `json:"scan_hash"`
	Signature string     `json:"signature"`
}

// Body returns the canonical hash/sign form.
//
// An empty Parts list is canonicalized to nil, so it hashes as JSON
// "parts":null whether the producer built nil or a non-nil empty slice. That
// is the only form a scan has after the wire boundary: wire.ScanFromPB (like
// every repeated-field converter) decodes zero parts to nil, and the Arbiter
// FSM recomputes scan_hash over that decoded message. Before this
// normalization a producer that built make([]PartScan, 0) — the ClickHouse
// scanner does for the empty scan of a table-set transition block — signed
// "parts":[] and every submission was rejected with "scan_hash does not match
// the scan body". For nil and non-empty Parts the body, and therefore every
// hash the FSM computes for a decoded scan, is byte-identical to before.
func (m ByteSideScanMsg) Body() ByteSideScanBody {
	parts := m.Parts
	if len(parts) == 0 {
		parts = nil
	}
	return ByteSideScanBody{ReplicaID: m.ReplicaID, BlockSeq: m.BlockSeq, Parts: parts}
}

// AnchorRef references the L2 anchor of one L3 block (§5.2).
type AnchorRef struct {
	L3BlockHash   string `json:"l3_block_hash"`
	StateRoot     string `json:"state_root"`
	L2TxRef       string `json:"l2_tx_ref,omitempty"`
	L2BlockNumber uint64 `json:"l2_block_number,omitempty"`
	DARef         string `json:"da_ref,omitempty"`
}

// SafeWatermark is the published safe-state tip (§8.5): the latest published
// manifest's snapshot id, safe block seq and manifest root. JSON tags mirror
// pb.SafeWatermark; the field names, order, types and tags are those of
// arbiter's fsm.SafeWatermark, so either converts to the other directly.
type SafeWatermark struct {
	SnapshotID   string `json:"snapshot_id,omitempty"`
	SafeBlockSeq uint64 `json:"safe_block_seq,omitempty"`
	ManifestRoot string `json:"manifest_root,omitempty"`
}

// NodeRegistration enters a data-plane node into FSM membership.
type NodeRegistration struct {
	NodeID        string     `json:"node_id"`
	Roles         []NodeRole `json:"roles"`
	Ed25519Pubkey []byte     `json:"ed25519_pubkey"`
	DialAddr      string     `json:"dial_addr,omitempty"`
	// RegistrationSeq orders one node's registrations once signed claims are
	// active (housegate spec 2026-10-10 §6.5): Apply accepts only a value
	// above the last one it applied for the node. It is part of the signed
	// body. Zero (omitted) keeps every pre-activation registration and its
	// canonical form byte-identical.
	RegistrationSeq uint64 `json:"registration_seq,omitempty"`
}

// SafePartMapping records where a promoted part landed in hg_safe.
type SafePartMapping struct {
	PartRowLtHash string `json:"part_row_lthash"`
	SafePartName  string `json:"safe_part_name"`
	PartPhysHash  string `json:"part_phys_hash,omitempty"`
}

// PromotionAck reports REPLACE PARTITION completion (§8.3).
type PromotionAck struct {
	NodeID                  string            `json:"node_id"`
	PromotionSeq            uint64            `json:"promotion_seq"`
	TableID                 string            `json:"table_id"`
	PartitionID             string            `json:"partition_id"`
	PostPartitionCommitment string            `json:"post_partition_commitment"`
	Parts                   []SafePartMapping `json:"parts"`
	// SafePartitionParts is the complete active inventory after REPLACE,
	// including previously-safe parts whose physical names may change.
	SafePartitionParts []SafePartMapping `json:"safe_partition_parts,omitempty"`
	Applied            bool              `json:"applied"`
	Detail             string            `json:"detail,omitempty"`
}

// CleanupAck acknowledges a scheduled unsafe cleanup.
type CleanupAck struct {
	NodeID       string `json:"node_id"`
	PromotionSeq uint64 `json:"promotion_seq"`
	TableID      string `json:"table_id"`
	PartitionID  string `json:"partition_id"`
	// RejectedBlockSeq echoes UnsafeCleanup.RejectedBlockSeq (clarification
	// C4). Zero (omitted) keeps every promotion cleanup acknowledgement's
	// canonical and signed body byte-identical.
	RejectedBlockSeq uint64 `json:"rejected_block_seq,omitempty"`
}

// MarshalText/UnmarshalText let TablePartition key JSON maps in FSM
// snapshots. NUL is the delimiter — table/partition ids never contain it.
func (p TablePartition) MarshalText() ([]byte, error) {
	return []byte(p.TableID + "\x00" + p.PartitionID), nil
}

func (p *TablePartition) UnmarshalText(b []byte) error {
	i := bytes.IndexByte(b, 0)
	if i < 0 {
		return fmt.Errorf("table partition key: missing NUL delimiter")
	}
	p.TableID, p.PartitionID = string(b[:i]), string(b[i+1:])
	return nil
}
