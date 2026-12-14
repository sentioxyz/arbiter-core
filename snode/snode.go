package snode

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"google.golang.org/grpc"

	"github.com/sentioxyz/arbiter-core"
	"github.com/sentioxyz/arbiter-core/authority"
	"github.com/sentioxyz/arbiter-core/dataplane"
	"github.com/sentioxyz/arbiter-core/dataplane/ddl"
	"github.com/sentioxyz/arbiter-core/dataplane/tableset"
)

// PayloadSpool is the intake's payload-before-write seam.
type PayloadSpool interface {
	Put(ctx context.Context, ref string, payload []byte) error
}

type Deps struct {
	Client   *dataplane.Client
	Conn     clickhouse.Conn
	Payloads PayloadSpool
	Logger   *slog.Logger
	// Registry is the table-registry follower (usually shared with the host,
	// which runs it). Nil keeps the role on its configured tables exactly as
	// before the dynamic table set.
	Registry dataplane.RegistryView
	// ClaimSigner is the indexer's on-chain signer key (housegate spec
	// 2026-10-10 D6). Set, the SNode signs RegisterNode, MarkActive, RCs,
	// promotion and cleanup acknowledgements and purge reports, keeps a
	// durable registration_seq, advertises signed_claims_v1, and serves only
	// Config.IndexerID's tables (spec §8). Nil is the legacy unsigned SNode,
	// byte for byte, which serves every table.
	ClaimSigner *authority.Signer
	// Now is the clock of the registration_seq floor and of token issue
	// times; nil is time.Now. Tests inject it.
	Now func() time.Time
}

// contextMutex is a zero-value mutex whose acquisition can be canceled.
type contextMutex struct {
	once  sync.Once
	token chan struct{}
}

func (m *contextMutex) init() {
	m.once.Do(func() {
		m.token = make(chan struct{}, 1)
		m.token <- struct{}{}
	})
}

func (m *contextMutex) Lock() {
	_ = m.LockContext(context.Background())
}

func (m *contextMutex) LockContext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.init()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-m.token:
		if err := ctx.Err(); err != nil {
			m.token <- struct{}{}
			return err
		}
		return nil
	}
}

func (m *contextMutex) Unlock() {
	m.init()
	m.token <- struct{}{}
}

type Role struct {
	cfg       Config
	d         Deps
	state     *stateStore
	journal   *intakeJournal
	authority *authority.Validator
	// follower, set with Config.FollowConsensusAuthority, replaces the static
	// authority validator.
	follower         *dataplane.AuthorityFollower
	intakeMu         contextMutex
	promotionLocksMu sync.Mutex
	promotionLocks   map[string]*sync.Mutex
	// ensureFn is the protocol-table lifecycle seam. New wires production to
	// ensureProtocolTablesMode; tests inject deterministic reconcile outcomes.
	ensureFn func(context.Context, ddl.Mode) error
	// tables is the table-set reconciler; nil when the host owns DDL.
	tables *tableset.Reconciler
	// genesisID is the genesis snapshot id signed messages bind; empty without a claim signer.
	genesisID string
	// audit is the owner hg_safe audit's state (owner_audit.go); nil only for
	// a Role built without New, which never audits.
	audit *ownerAuditState
	// auditPassMu serializes the owner audit's full passes.
	auditPassMu sync.Mutex
	// settle counts the settle answers (settle.go); its zero value is ready.
	settle settleCounters
	// membershipMu serializes Register and Deactivate; registerSent records
	// that this Role sent a RegisterNode, so Deactivate has something to
	// withdraw.
	membershipMu sync.Mutex
	registerSent bool
	// lease renews the membership lease while this Role is Active; nil
	// without a claim signer, which cannot sign renewals.
	lease *dataplane.LeaseRenewer
}

func New(cfg Config, d Deps) (*Role, error) {
	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("snode config: %w", err)
	}
	if len(cfg.Tables) == 0 && (d.Registry == nil || d.ClaimSigner == nil) {
		return nil, errors.New("snode config: at least one table schema is required; only a signing SNode that follows the table registry may own no genesis table")
	}
	if d.Client == nil {
		return nil, fmt.Errorf("snode: dataplane client is required")
	}
	if d.Logger == nil {
		d.Logger = slog.Default()
	}
	genesisID, err := claimGenesisSnapshotID(cfg, d.ClaimSigner != nil)
	if err != nil {
		return nil, fmt.Errorf("snode config: %w", err)
	}
	st, err := openStateStore(cfg.StateDir)
	if err != nil {
		return nil, err
	}
	journal, err := openIntakeJournal(cfg.StateDir)
	if err != nil {
		return nil, err
	}
	r := &Role{
		cfg:       cfg,
		d:         d,
		state:     st,
		journal:   journal,
		authority: authorityValidator(cfg.AuthorityAddresses),
		genesisID: genesisID,
		audit:     newOwnerAuditState(d.Conn != nil),
	}
	if cfg.FollowConsensusAuthority {
		anchorGenesis, err := claimGenesisSnapshotID(cfg, true)
		if err != nil {
			return nil, fmt.Errorf("snode config: follow_consensus_authority: %w", err)
		}
		follower, err := dataplane.NewAuthorityFollower(d.Client, dataplane.AuthorityFollowerConfig{
			Anchor: authority.AuthorityAnchor{
				NetworkID: cfg.NetworkID, GenesisSnapshotID: anchorGenesis,
				Epoch: cfg.AuthorityTrustEpoch, Addresses: cfg.AuthorityAddresses, Threshold: cfg.AuthorityTrustThreshold,
				OperationsAddresses: cfg.AuthorityTrustOperationsAddresses,
			},
			StateDir: cfg.StateDir, PollInterval: cfg.AuthorityPollInterval, MaxTokenAge: authorityMaxTokenAge,
		}, d.Logger)
		if err != nil {
			return nil, fmt.Errorf("snode: %w", err)
		}
		r.follower = follower
		epoch, addrs, fork := follower.Current()
		d.Logger.Info("snode follows the committed authority set",
			"anchor_epoch", cfg.AuthorityTrustEpoch, "verified_epoch", epoch, "authority_addresses", addrs,
			"operational_addresses", follower.OperationalAddresses(), "fork", fork)
	}
	r.ensureFn = r.ensureProtocolTablesMode
	if cfg.protocolTables != ddl.ModeOff && d.Conn != nil {
		tables, err := tableset.New(tableset.Config{
			Pinned: r.pinned(), Genesis: cfg.Tables, Interval: cfg.ProtocolTablesReconcile, SweepDecommissioned: true,
			Owner: r.ownerFilter(),
		}, tableset.Deps{
			Conn: d.Conn, Registry: d.Registry, Arbiter: r.purgeArbiter(),
			Quiescent: r.tableQuiescent, Dropped: r.forgetDroppedTable, Logger: d.Logger,
		})
		if err != nil {
			return nil, fmt.Errorf("snode: %w", err)
		}
		r.tables = tables
	} else if d.Registry != nil {
		if cfg.protocolTables == ddl.ModeOff {
			return nil, errors.New("snode: following the table registry requires managed protocol tables")
		}
		return nil, errors.New("snode: following the table registry requires a clickhouse connection")
	}
	if d.ClaimSigner != nil {
		r.lease = dataplane.NewLeaseRenewer(d.Client, cfg.NodeID, cfg.LeaseRenewInterval, r.signLeaseRenewal, d.Logger)
		d.Logger.Info("snode signs its arbiter messages with the indexer key",
			"node_id", cfg.NodeID, "indexer_id", cfg.IndexerID, "signer", d.ClaimSigner.Address(),
			"network_id", cfg.NetworkID, "genesis_snapshot_id", genesisID)
	}
	return r, nil
}

// Register registers this SNode and marks it active. With a claim signer both
// requests carry one durable registration_seq and the indexer key's
// signatures; WithLeaderRetry resends the identical requests, so a retry
// after an uncertain commit repeats the same seq.
func (r *Role) Register(ctx context.Context) error {
	r.membershipMu.Lock()
	defer r.membershipMu.Unlock()
	if err := r.ensureProtocolTables(ctx); err != nil {
		return err
	}
	reg, mark, err := r.registrationRequests()
	if err != nil {
		return fmt.Errorf("register snode: %w", err)
	}
	r.registerSent = true
	if err := r.d.Client.WithLeaderRetry(ctx, func(ctx context.Context, conn *grpc.ClientConn) error {
		_, err := pb.NewMembershipClient(conn).RegisterNode(ctx, reg)
		return err
	}); err != nil {
		return fmt.Errorf("register snode: %w", err)
	}
	if err := r.d.Client.WithLeaderRetry(ctx, func(ctx context.Context, conn *grpc.ClientConn) error {
		_, err := pb.NewMembershipClient(conn).MarkActive(ctx, mark)
		return err
	}); err != nil {
		return fmt.Errorf("mark snode active: %w", err)
	}
	if r.lease != nil {
		r.lease.Activate(mark.GetRegistrationSeq(), mark)
	}
	return nil
}

// Deactivate withdraws this SNode from source selection: it sends a fresh
// RegisterNode at a new registration_seq and no MarkActive, which the arbiter
// FSM applies as Active → Syncing (the re-registration rule). New statements
// of the indexer's tables then answer the retryable SOURCE_UNAVAILABLE;
// statements already bound to this SNode keep their source, and its result
// claims still bind when it returns. The next Register returns it through
// Syncing to Active. A Role that never sent a RegisterNode has nothing to
// withdraw and sends nothing. Repeated calls are safe: each moves the
// registration forward and leaves the node Syncing. Hosts call it on startup
// rollback and graceful shutdown, under a short deadline. Deactivate stops
// the lease renewals first, so a renewal never re-activates a withdrawn node.
// A crash leaves the node Active until it restarts, an operator evicts it,
// or, once membership_lease_l2_blocks is committed, its lease expires.
func (r *Role) Deactivate(ctx context.Context) error {
	r.membershipMu.Lock()
	defer r.membershipMu.Unlock()
	if r.lease != nil {
		r.lease.Deactivate()
	}
	if !r.registerSent {
		return nil
	}
	reg, _, err := r.registrationRequests()
	if err != nil {
		return fmt.Errorf("deactivate snode: %w", err)
	}
	if err := r.d.Client.WithLeaderRetry(ctx, func(ctx context.Context, conn *grpc.ClientConn) error {
		_, err := pb.NewMembershipClient(conn).RegisterNode(ctx, reg)
		return err
	}); err != nil {
		return fmt.Errorf("deactivate snode: %w", err)
	}
	return nil
}

// PromotedUnsafeParts returns the hg_unsafe part names of tableID that an
// applied promotion already copied into hg_safe and whose cleanup has not
// yet been journaled. HouseGate's storage-integrity read surface excludes
// them in unsafe_latest mode (rewriter.StorageIntegrityReadState); pass the
// Role straight into housegate.Options.StorageIntegrityReadState.
func (r *Role) PromotedUnsafeParts(tableID string) ([]string, error) {
	if err := r.requireOwned(tableID); err != nil {
		return nil, err
	}
	return r.state.PromotedUnsafeParts(tableID)
}

// Prepare converges every durable non-terminal intake visible at the time of
// the call. Repeated calls are safe and re-scan the journal; a caller waiting
// behind another intake transition may cancel its acquisition through ctx.
func (r *Role) Prepare(ctx context.Context) error {
	if err := r.convergeStartup(ctx); err != nil {
		return fmt.Errorf("converge staged intake: %w", err)
	}
	return nil
}

// Run preserves the original Role lifecycle without publishing a readiness
// notification. Hosts that gate externally reachable services should use
// RunWithReady instead.
func (r *Role) Run(ctx context.Context) error {
	return r.RunWithReady(ctx, nil)
}

// RunWithReady prepares the Role and launches every configured long-lived
// worker to a local barrier before invoking ready at most once. The callback
// reports local lifecycle ownership only; it does not mean the remote promotion
// stream has registered or acknowledged the subscription. Cancellation can
// race the callback, so hosts with a transactional startup gate must re-check
// their own lifecycle after readiness. A cancellation already observed before
// the callback suppresses it. If ready panics, all barrier workers are canceled
// and joined before the panic continues.
//
// From the start, and for as long as it runs, the Role re-sends in the
// background the cleanup acknowledgements it owes the arbiter
// (Config.CleanupAckResendInterval). Startup does not wait for them: the purge
// gate holds only the tables they belong to, including in the startup pass.
//
// After Prepare the Role audits its hg_safe against its acknowledged
// inventory (Config.OwnerAudit) and, for as long as it runs, re-audits every
// table after a ClickHouse restart; in repair mode a table is not ready until
// its audit completed clean. The audit never fails the role.
func (r *Role) RunWithReady(ctx context.Context, ready func()) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopResender := r.startCleanupAckResender(runCtx)
	defer stopResender()
	stopLease := r.startLeaseRenewer(runCtx)
	defer stopLease()
	stopFollower, err := r.startAuthorityFollower(runCtx)
	if err != nil {
		return err
	}
	defer stopFollower()
	// The periodic verifier first fires after an interval. Ensure before
	// Prepare so startup convergence never touches ClickHouse in an unverified
	// protocol-table state, including when Run is called without Register.
	registryChanged, err := r.startupEnsure(runCtx)
	if err != nil {
		return err
	}
	if err := r.Prepare(runCtx); err != nil {
		return err
	}
	stopOwnerAudit := r.startOwnerAudit(runCtx)
	defer stopOwnerAudit()
	runSubscription := func(ctx context.Context) error {
		return r.d.Client.RunPromotionSubscriptionWithSettle(ctx, r.cfg.NodeID, r.follower != nil, func(cmd *pb.PromotionCommand) error {
			return r.dispatchPromotionCommand(ctx, cmd)
		})
	}
	workers := roleWorkers{subscription: runSubscription}
	if r.cfg.protocolTables != ddl.ModeOff {
		workers.reconcile = func(ctx context.Context) error {
			return r.reconcileProtocolTablesFrom(ctx, registryChanged)
		}
	}
	return r.resolveWorkerErrors(newRoleWorkerCoordinator(runCtx, cancel, ready, workers).run())
}

// startLeaseRenewer renews the membership lease in the background while the
// Role is Active (after Register, until Deactivate) for as long as ctx lives;
// the returned stop waits for it. Without a claim signer it does nothing.
func (r *Role) startLeaseRenewer(ctx context.Context) func() {
	if r.lease == nil {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); r.lease.Run(ctx) }()
	return func() { cancel(); <-done }
}

func (r *Role) pinned() ddl.Pinned {
	return ddl.Pinned{
		UnsafeDB: r.cfg.UnsafeDatabase, SafeDB: r.cfg.SafeDatabase, PromoteDB: r.cfg.PromoteDatabase,
		NodeID: r.cfg.NodeID, KeeperShardID: r.cfg.KeeperShardID,
	}
}

func (r *Role) ensureProtocolTables(ctx context.Context) error {
	return r.ensureFn(ctx, r.cfg.protocolTables)
}

// startupEnsure runs the startup pass and returns the registry wake channel
// armed before it, so a version accepted while that pass runs wakes the
// periodic loop's first iteration instead of waiting out the interval.
func (r *Role) startupEnsure(ctx context.Context) (<-chan struct{}, error) {
	registryChanged, _ := r.tables.Wake()
	if err := r.ensureProtocolTables(ctx); err != nil {
		return nil, err
	}
	return registryChanged, nil
}

func (r *Role) ensureProtocolTablesMode(ctx context.Context, mode ddl.Mode) error {
	if mode == ddl.ModeOff {
		return nil
	}
	if r.tables == nil {
		return errors.New("snode: clickhouse connection is required to ensure protocol tables")
	}
	if r.d.Registry != nil {
		if err := dataplane.WaitReady(ctx, r.d.Registry, r.cfg.RegistryStartupTimeout); err != nil {
			return fmt.Errorf("snode: %w", err)
		}
	}
	if err := r.tables.Reconcile(ctx, mode); err != nil {
		return fmt.Errorf("snode: ensure protocol tables: %w", err)
	}
	return nil
}

type roleWorkers struct {
	subscription func(context.Context) error
	reconcile    func(context.Context) error
}

type roleWorkerKind uint8

const (
	roleWorkerSubscription roleWorkerKind = iota
	roleWorkerReconcile
)

type roleWorker struct {
	kind       roleWorkerKind
	run        func(context.Context) error
	beforeExit func()
	exited     chan struct{}
}

type roleWorkerResult struct {
	kind roleWorkerKind
	err  error
}

type roleWorkerErrors struct {
	subscription error
	reconcile    error
	first        roleWorkerKind
	hasFirst     bool
}

func (e *roleWorkerErrors) add(result roleWorkerResult) {
	if !e.hasFirst {
		e.first = result.kind
		e.hasFirst = true
	}
	switch result.kind {
	case roleWorkerSubscription:
		e.subscription = result.err
	case roleWorkerReconcile:
		e.reconcile = result.err
	}
}

// Err preserves the historical error priority: a non-cancellation reconcile
// failure wins; otherwise the subscription result is authoritative.
func (e roleWorkerErrors) Err() error {
	if e.reconcile != nil && !errors.Is(e.reconcile, context.Canceled) {
		return e.reconcile
	}
	return e.subscription
}

func (r *Role) resolveWorkerErrors(errs roleWorkerErrors) error {
	if errs.hasFirst && errs.first == roleWorkerSubscription {
		// The coordinator canceled reconcile because the subscription stopped.
		// A non-cancellation reconcile result is therefore an artifact to report,
		// not a replacement for the subscription's authoritative cause.
		if errs.reconcile != nil && !errors.Is(errs.reconcile, context.Canceled) {
			r.d.Logger.Warn("protocol table reconcile stopped while the subscription was failing", "err", errs.reconcile)
		}
		return errs.subscription
	}
	return errs.Err()
}

type roleWorkerCoordinator struct {
	ctx      context.Context
	cancel   context.CancelFunc
	ready    func()
	workers  []roleWorker
	launched chan struct{}
	activate chan struct{}
	abort    chan struct{}
	results  chan roleWorkerResult
	workerWG sync.WaitGroup
	decided  bool
	stopped  bool
	joined   bool
}

func newRoleWorkerCoordinator(
	ctx context.Context,
	cancel context.CancelFunc,
	ready func(),
	configured roleWorkers,
) *roleWorkerCoordinator {
	workers := make([]roleWorker, 0, 2)
	if configured.subscription != nil {
		workers = append(workers, roleWorker{
			kind:   roleWorkerSubscription,
			run:    configured.subscription,
			exited: make(chan struct{}),
		})
	}
	if configured.reconcile != nil {
		workers = append(workers, roleWorker{
			kind:   roleWorkerReconcile,
			run:    configured.reconcile,
			exited: make(chan struct{}),
		})
	}
	return &roleWorkerCoordinator{
		ctx:      ctx,
		cancel:   cancel,
		ready:    ready,
		workers:  workers,
		launched: make(chan struct{}, len(workers)),
		activate: make(chan struct{}),
		abort:    make(chan struct{}),
		results:  make(chan roleWorkerResult, len(workers)),
	}
}

// roleWorkerCoordinator uses a launch barrier so readiness is published only after
// all local worker goroutines are owned by this invocation. Workers also honor
// context cancellation while parked at the barrier. The checks around ready
// narrow, but cannot remove, the race between a concurrent cancellation and a
// callback with external effects.
func (c *roleWorkerCoordinator) run() roleWorkerErrors {
	c.launch()
	defer func() {
		if c.joined {
			return
		}
		c.abortWorkers()
		_ = c.join(nil)
	}()

	if c.ctx.Err() != nil {
		c.abortWorkers()
		return c.join(nil)
	}
	if c.ready != nil {
		c.ready()
	}
	if c.ctx.Err() != nil {
		c.abortWorkers()
	} else {
		c.activateWorkers()
	}
	return c.join(nil)
}

func (c *roleWorkerCoordinator) launch() {
	c.workerWG.Add(len(c.workers))
	for _, worker := range c.workers {
		go func() {
			defer c.workerWG.Done()
			defer close(worker.exited)
			c.launched <- struct{}{}
			if c.awaitWorkerActivation() {
				c.results <- roleWorkerResult{kind: worker.kind, err: worker.run(c.ctx)}
			} else {
				c.results <- roleWorkerResult{kind: worker.kind, err: c.ctx.Err()}
			}
			if worker.beforeExit != nil {
				worker.beforeExit()
			}
		}()
	}
	for range c.workers {
		<-c.launched
	}
}

// awaitWorkerActivation observes cancellation while parked, but leaves the
// activate-or-abort decision to the coordinator. This makes its post-ready
// cancellation check authoritative even when both the context and a barrier
// channel become ready before a worker is scheduled.
func (c *roleWorkerCoordinator) awaitWorkerActivation() bool {
	select {
	case <-c.activate:
		return true
	case <-c.abort:
		return false
	case <-c.ctx.Done():
		select {
		case <-c.activate:
			return true
		case <-c.abort:
			return false
		}
	}
}

func (c *roleWorkerCoordinator) stop() {
	if c.stopped {
		return
	}
	c.stopped = true
	c.cancel()
}

func (c *roleWorkerCoordinator) abortWorkers() {
	if c.decided {
		return
	}
	c.decided = true
	c.stop()
	close(c.abort)
}

func (c *roleWorkerCoordinator) activateWorkers() {
	if c.decided {
		return
	}
	c.decided = true
	close(c.activate)
}

func (c *roleWorkerCoordinator) join(first *roleWorkerResult) roleWorkerErrors {
	var errs roleWorkerErrors
	received := 0
	if first != nil {
		errs.add(*first)
		received = 1
		c.stop()
	}
	for received < len(c.workers) {
		result := <-c.results
		errs.add(result)
		if received == 0 {
			c.stop()
		}
		received++
	}
	c.workerWG.Wait()
	c.joined = true
	return errs
}

func (r *Role) reconcileProtocolTables(ctx context.Context) error {
	registryChanged, _ := r.tables.Wake()
	return r.reconcileProtocolTablesFrom(ctx, registryChanged)
}

// reconcileProtocolTablesFrom is the periodic verify loop. registryChanged is
// the registry wake channel armed before the pass that preceded the loop. Each
// iteration re-arms the wake channels before its pass, never after it:
// RegistryView.Changed only closes for a version accepted after the call, so
// arming after a pass would miss a version accepted during it until the timer
// fired.
func (r *Role) reconcileProtocolTablesFrom(ctx context.Context, registryChanged <-chan struct{}) error {
	_, triggered := r.tables.Wake()
	interval := r.cfg.ProtocolTablesReconcile
	maxFailures := r.cfg.ProtocolTablesMaxFailures
	if maxFailures <= 0 {
		maxFailures = ddl.DefaultReconcileMaxFailures
	}
	consecutive := 0
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		case <-registryChanged:
		case <-triggered:
		}

		registryChanged, triggered = r.tables.Wake()
		err := r.ensureFn(ctx, ddl.ModeVerifyOnly)
		switch {
		case err == nil:
			consecutive = 0
			timer.Reset(min(interval, r.tables.NextDelay()))
		case ctx.Err() != nil:
			return ctx.Err()
		case ddl.FatalReconcileError(err):
			return fmt.Errorf("snode: reconcile protocol tables: %w", err)
		default:
			consecutive++
			if consecutive >= maxFailures {
				return fmt.Errorf("snode: reconcile protocol tables failed %d consecutive times: %w", consecutive, err)
			}
			backoff := ddl.ReconcileBackoff(consecutive, interval)
			r.d.Logger.Warn("protocol table reconcile failed; retrying",
				"consecutive_failures", consecutive,
				"max_failures", maxFailures,
				"retry_in", backoff,
				"err", err,
			)
			timer.Reset(backoff)
		}
	}
}

func authorityValidator(addresses []string) *authority.Validator {
	allow := make(map[string]bool, len(addresses))
	for _, addr := range addresses {
		allow[strings.ToLower(addr)] = true
	}
	// Promotion and cleanup are operational commands, signed by the leader's
	// one online key: single-signature whatever the governance threshold.
	return &authority.Validator{AllowedAddresses: allow, MaxTokenAge: authorityMaxTokenAge, Threshold: 1}
}

// authorityMaxTokenAge bounds promotion and cleanup token age; re-sends
// re-sign, so a short age is safe.
const authorityMaxTokenAge = time.Minute

func (r *Role) authorizePromotion(ctx context.Context, cmd arbiter.PromoteSafePartition, jws string) error {
	if r.follower != nil {
		_, err := r.follower.AuthorizePromotion(ctx, cmd, jws)
		return err
	}
	_, err := r.authority.AuthorizePromotion(cmd, jws)
	return err
}

func (r *Role) authorizeCleanup(ctx context.Context, cmd arbiter.UnsafeCleanup, jws string) error {
	if r.follower != nil {
		_, err := r.follower.AuthorizeCleanup(ctx, cmd, jws)
		return err
	}
	_, err := r.authority.AuthorizeCleanup(cmd, jws)
	return err
}

// startAuthorityFollower refreshes the followed authority history once and
// then keeps it fresh until ctx ends. An arbiter without GetConsensusHistory
// fails startup: following is explicitly configured and must not degrade to
// the static allowlist. Any other refresh failure keeps the persisted set.
func (r *Role) startAuthorityFollower(ctx context.Context) (func(), error) {
	if r.follower == nil {
		return func() {}, nil
	}
	if err := r.follower.Refresh(ctx); err != nil {
		if errors.Is(err, dataplane.ErrAuthorityHistoryUnimplemented) {
			return nil, fmt.Errorf("snode: %w", err)
		}
		r.d.Logger.Warn("initial authority history refresh failed; using the persisted authority set", "err", err)
	}
	fctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = r.follower.Run(fctx)
	}()
	return func() { cancel(); <-done }, nil
}

func (r *Role) promotionLock(k partitionKey) *sync.Mutex {
	ks := key(k.Table, k.Partition)
	r.promotionLocksMu.Lock()
	defer r.promotionLocksMu.Unlock()
	if r.promotionLocks == nil {
		r.promotionLocks = map[string]*sync.Mutex{}
	}
	if r.promotionLocks[ks] == nil {
		r.promotionLocks[ks] = &sync.Mutex{}
	}
	return r.promotionLocks[ks]
}

// dispatchPromotionCommand runs one promotion subscription command. A failed
// command is returned so the subscription redelivers it, and logged at error
// level first: without the log a wedged promotion retried every few seconds
// with no trace on the source. A cleanup the arbiter already acknowledged is
// not redelivered; when only clearing its owed acknowledgement failed, the log
// says that the background resender retries it.
func (r *Role) dispatchPromotionCommand(ctx context.Context, cmd *pb.PromotionCommand) error {
	if cmd == nil {
		return nil
	}
	var err error
	if cmd.GetSettle() != (cmd.GetSettleProof() != nil) || (cmd.GetSettle() && cmd.GetPromote() == nil) {
		return fmt.Errorf("settle requires both a promotion and its governance proof")
	}
	switch m := cmd.GetCmd().(type) {
	case *pb.PromotionCommand_Promote:
		if err = r.handlePromote(ctx, m.Promote, cmd.GetAuthorityJws(), cmd.GetSettleProof()); err != nil {
			msg := "promotion failed; the subscription redelivers it"
			if cmd.GetSettle() {
				msg = "settle answer failed; the leader sends the promotion again while its settle is active"
			}
			r.d.Logger.Error(msg,
				"promotion_seq", m.Promote.GetPromotionSeq(), "table", m.Promote.GetTableId(),
				"partition", m.Promote.GetPartitionId(), "err", err)
		}
	case *pb.PromotionCommand_Cleanup:
		if err = r.handleCleanup(ctx, m.Cleanup, cmd.GetAuthorityJws()); err != nil {
			msg := "unsafe cleanup failed; the subscription redelivers it"
			if errors.Is(err, errOwedAckNotCleared) {
				// The arbiter has the acknowledgement and does not redeliver the
				// cleanup; only the background resender clears the owed entry.
				msg = "unsafe cleanup acknowledged, but clearing its owed acknowledgement failed; the background resender retries it"
			}
			r.d.Logger.Error(msg,
				"promotion_seq", m.Cleanup.GetPromotionSeq(), "rejected_block_seq", m.Cleanup.GetRejectedBlockSeq(),
				"table", m.Cleanup.GetTableId(), "partition", m.Cleanup.GetPartitionId(), "err", err)
		}
	default:
		r.d.Logger.Warn("unknown promotion command", "type", fmt.Sprintf("%T", cmd.GetCmd()))
	}
	return err
}
