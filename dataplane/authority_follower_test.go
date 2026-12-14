package dataplane

import (
	"context"
	"encoding/hex"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/crypto"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/sentioxyz/arbiter-core"
	"github.com/sentioxyz/arbiter-core/authority"
	"github.com/sentioxyz/arbiter-core/wire"
)

const (
	followNetwork = "devnet-follow"
	followGenesis = "0xfollowgenesis"
)

func followSigner(t *testing.T) *authority.Signer {
	t.Helper()
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	s, err := authority.NewSignerFromHex(hex.EncodeToString(crypto.FromECDSA(key)))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func followRotation(t *testing.T, by *authority.Signer, epoch uint64, to *authority.Signer) *pb.UpdateConsensusParamsCmd {
	t.Helper()
	u := arbiter.ConsensusParamsUpdate{
		NetworkID: followNetwork, GenesisSnapshotID: followGenesis, ExpectedEpoch: epoch,
		PreviousParamsDigest: "0xprev", MaxWriters: 1, AuthorityAddresses: []string{to.Address()},
	}
	jws, err := by.SignConsensusParamsUpdateAt(u, 1)
	if err != nil {
		t.Fatal(err)
	}
	return &pb.UpdateConsensusParamsCmd{Update: wire.ConsensusParamsUpdateToPB(u), AuthorityJws: jws}
}

// fakeHistory serves a mutable committed history.
type fakeHistory struct {
	updates []*pb.UpdateConsensusParamsCmd
	current *uint64 // overrides current_epoch when set
	err     error
	calls   int
}

func (h *fakeHistory) fetch(_ context.Context, from uint64) (*pb.ConsensusHistory, error) {
	h.calls++
	if h.err != nil {
		return nil, h.err
	}
	current := uint64(len(h.updates))
	if h.current != nil {
		current = *h.current
	}
	out := &pb.ConsensusHistory{NetworkId: followNetwork, GenesisSnapshotId: followGenesis, CurrentEpoch: current}
	if from < current && int(current) <= len(h.updates) {
		out.Updates = h.updates[from:current]
	}
	return out, nil
}

func newFollower(t *testing.T, dir string, anchorEpoch uint64, anchor *authority.Signer, h *fakeHistory) *AuthorityFollower {
	t.Helper()
	f, err := NewAuthorityFollower(nil, AuthorityFollowerConfig{
		Anchor:   authority.AuthorityAnchor{NetworkID: followNetwork, GenesisSnapshotID: followGenesis, Epoch: anchorEpoch, Addresses: []string{anchor.Address()}},
		StateDir: dir, MaxTokenAge: time.Minute,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	f.fetch = h.fetch
	return f
}

func promotion() arbiter.PromoteSafePartition {
	return arbiter.PromoteSafePartition{PromotionSeq: 9, TableID: "t", PartitionID: "p", BasePartitionRoot: "0xbase"}
}

func signedPromotion(t *testing.T, s *authority.Signer, epoch uint64) string {
	t.Helper()
	tok, err := s.SignPromotionWithContext(promotion(), authority.ConsensusContext{NetworkID: followNetwork, GenesisSnapshotID: followGenesis, AuthorityEpoch: epoch})
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func TestAuthorityFollowerAdoptsRotationOnDemand(t *testing.T) {
	ctx := context.Background()
	a, b := followSigner(t), followSigner(t)
	h := &fakeHistory{}
	f := newFollower(t, t.TempDir(), 0, a, h)

	if _, err := f.AuthorizePromotion(ctx, promotion(), signedPromotion(t, a, 0)); err != nil {
		t.Fatalf("anchor set: %v", err)
	}
	if h.calls != 0 {
		t.Fatalf("a current-epoch token fetched history %d times", h.calls)
	}
	// Rotation a -> b commits; the first token of epoch 1 refreshes on demand.
	h.updates = append(h.updates, followRotation(t, a, 0, b))
	if _, err := f.AuthorizePromotion(ctx, promotion(), signedPromotion(t, b, 1)); err != nil {
		t.Fatalf("new key after rotation: %v", err)
	}
	if epoch, addrs, _ := f.Current(); epoch != 1 || addrs[0] != strings.ToLower(b.Address()) {
		t.Fatalf("current = %d %v", epoch, addrs)
	}
	// The rotated-out key no longer authorizes anything, at either epoch.
	if _, err := f.AuthorizePromotion(ctx, promotion(), signedPromotion(t, a, 1)); err == nil {
		t.Fatal("rotated-out key accepted at the new epoch")
	}
	if _, err := f.AuthorizePromotion(ctx, promotion(), signedPromotion(t, a, 0)); err == nil {
		t.Fatal("old-epoch token accepted")
	}
	// A token claiming an epoch nobody committed is refused after the refresh.
	if _, err := f.AuthorizePromotion(ctx, promotion(), signedPromotion(t, b, 2)); err == nil {
		t.Fatal("future-epoch token accepted")
	}
}

func TestAuthorityFollowerPersistsAndNeverRollsBack(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	a, b := followSigner(t), followSigner(t)
	h := &fakeHistory{updates: []*pb.UpdateConsensusParamsCmd{followRotation(t, a, 0, b)}}
	f := newFollower(t, dir, 0, a, h)
	if err := f.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	// Restart against an unreachable arbiter: the persisted epoch stays in force.
	down := &fakeHistory{err: status.Error(codes.Unavailable, "down")}
	g := newFollower(t, dir, 0, a, down)
	if epoch, _, _ := g.Current(); epoch != 1 {
		t.Fatalf("restored epoch = %d", epoch)
	}
	if err := g.Refresh(ctx); err == nil {
		t.Fatal("unavailable refresh succeeded")
	}
	if _, err := g.AuthorizePromotion(ctx, promotion(), signedPromotion(t, b, 1)); err != nil {
		t.Fatalf("persisted set while unreachable: %v", err)
	}
	// A lagging voter answering epoch 0 does not roll the chain back.
	zero := uint64(0)
	lag := &fakeHistory{updates: h.updates, current: &zero}
	g.fetch = lag.fetch
	if err := g.Refresh(ctx); err != nil {
		t.Fatalf("lagging answer: %v", err)
	}
	if epoch, _, _ := g.Current(); epoch != 1 {
		t.Fatalf("rolled back to %d", epoch)
	}
	if _, err := g.AuthorizePromotion(ctx, promotion(), signedPromotion(t, a, 0)); err == nil {
		t.Fatal("old set accepted after a lagging answer")
	}
}

func TestAuthorityFollowerForkFailsClosedUntilReanchored(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	a, b, x := followSigner(t), followSigner(t), followSigner(t)
	h := &fakeHistory{updates: []*pb.UpdateConsensusParamsCmd{followRotation(t, a, 0, b)}}
	f := newFollower(t, dir, 0, a, h)
	if err := f.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	// The leaked bootstrap key a signs an alternative epoch-0 update.
	h.updates = []*pb.UpdateConsensusParamsCmd{followRotation(t, a, 0, x)}
	if err := f.Refresh(ctx); !errors.Is(err, authority.ErrAuthorityFork) {
		t.Fatalf("refresh err = %v, want fork", err)
	}
	if _, err := f.AuthorizePromotion(ctx, promotion(), signedPromotion(t, b, 1)); !errors.Is(err, authority.ErrAuthorityFork) {
		t.Fatalf("authorize after fork = %v", err)
	}
	// The fork survives a restart with the same anchor.
	g := newFollower(t, dir, 0, a, &fakeHistory{})
	if _, _, fork := g.Current(); fork == "" {
		t.Fatal("fork report lost on restart")
	}
	// The operator re-anchors at the recovery epoch: following resumes.
	h2 := &fakeHistory{updates: []*pb.UpdateConsensusParamsCmd{followRotation(t, a, 0, b)}}
	r := newFollower(t, dir, 1, b, h2)
	if _, _, fork := r.Current(); fork != "" {
		t.Fatalf("re-anchor kept the fork: %s", fork)
	}
	if _, err := r.AuthorizePromotion(ctx, promotion(), signedPromotion(t, b, 1)); err != nil {
		t.Fatalf("after re-anchor: %v", err)
	}
}

func TestAuthorityFollowerRefreshErrors(t *testing.T) {
	ctx := context.Background()
	a := followSigner(t)
	f := newFollower(t, t.TempDir(), 0, a, &fakeHistory{err: status.Error(codes.Unimplemented, "unknown service")})
	if err := f.Refresh(ctx); !errors.Is(err, ErrAuthorityHistoryUnimplemented) {
		t.Fatalf("err = %v", err)
	}
	other := &fakeHistory{}
	f.fetch = func(ctx context.Context, from uint64) (*pb.ConsensusHistory, error) {
		h, _ := other.fetch(ctx, from)
		h.NetworkId = "other"
		return h, nil
	}
	if err := f.Refresh(ctx); err == nil || !strings.Contains(err.Error(), "serves network") {
		t.Fatalf("network err = %v", err)
	}
	// An outsider's update is refused and changes nothing.
	x := followSigner(t)
	bad := &fakeHistory{updates: []*pb.UpdateConsensusParamsCmd{followRotation(t, x, 0, x)}}
	f.fetch = bad.fetch
	if err := f.Refresh(ctx); err == nil {
		t.Fatal("outsider update accepted")
	}
	if epoch, _, fork := f.Current(); epoch != 0 || fork != "" {
		t.Fatalf("current = %d fork %q", epoch, fork)
	}
}

func TestNewAuthorityFollowerValidates(t *testing.T) {
	a := followSigner(t)
	anchor := authority.AuthorityAnchor{NetworkID: followNetwork, GenesisSnapshotID: followGenesis, Addresses: []string{a.Address()}}
	for name, cfg := range map[string]AuthorityFollowerConfig{
		"no dir": {Anchor: anchor, MaxTokenAge: time.Minute},
		"no age": {Anchor: anchor, StateDir: t.TempDir()},
		"anchor": {Anchor: authority.AuthorityAnchor{NetworkID: followNetwork}, StateDir: t.TempDir(), MaxTokenAge: time.Minute},
	} {
		if _, err := NewAuthorityFollower(nil, cfg, nil); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// TestAuthorityFollowerAdoptsOperationsAuthority (arbiter#173 Slice 2): the
// update that sets the operations set moves promotion authorization to it
// alone on demand, and a governance revocation removes a key; the set
// survives a restart.
func TestAuthorityFollowerAdoptsOperationsAuthority(t *testing.T) {
	ctx := context.Background()
	g, o1, o2 := followSigner(t), followSigner(t), followSigner(t)
	ops := func(by *authority.Signer, epoch uint64, set ...*authority.Signer) *pb.UpdateConsensusParamsCmd {
		t.Helper()
		u := arbiter.ConsensusParamsUpdate{
			NetworkID: followNetwork, GenesisSnapshotID: followGenesis, ExpectedEpoch: epoch,
			PreviousParamsDigest: "0xprev", MaxWriters: 1, AuthorityAddresses: []string{g.Address()},
		}
		for _, s := range set {
			u.OperationsAuthorityAddresses = append(u.OperationsAuthorityAddresses, s.Address())
		}
		jws, err := by.SignConsensusParamsUpdateAt(u, 1)
		if err != nil {
			t.Fatal(err)
		}
		return &pb.UpdateConsensusParamsCmd{Update: wire.ConsensusParamsUpdateToPB(u), AuthorityJws: jws}
	}
	h := &fakeHistory{}
	dir := t.TempDir()
	f := newFollower(t, dir, 0, g, h)
	if got := f.OperationalAddresses(); len(got) != 1 || got[0] != strings.ToLower(g.Address()) {
		t.Fatalf("before the set: %v", got)
	}
	h.updates = append(h.updates, ops(g, 0, o1, o2))
	if _, err := f.AuthorizePromotion(ctx, promotion(), signedPromotion(t, o1, 1)); err != nil {
		t.Fatalf("operations key after activation: %v", err)
	}
	if _, err := f.AuthorizePromotion(ctx, promotion(), signedPromotion(t, g, 1)); err == nil {
		t.Fatal("governance key signed a promotion after activation")
	}
	h.updates = append(h.updates, ops(g, 1, o1))
	if _, err := f.AuthorizePromotion(ctx, promotion(), signedPromotion(t, o2, 2)); err == nil {
		t.Fatal("revoked operations key accepted")
	}
	if got := f.OperationalAddresses(); len(got) != 1 || got[0] != strings.ToLower(o1.Address()) {
		t.Fatalf("after revocation: %v", got)
	}
	restarted := newFollower(t, dir, 0, g, h)
	if _, err := restarted.AuthorizePromotion(ctx, promotion(), signedPromotion(t, o1, 2)); err != nil {
		t.Fatalf("after restart: %v", err)
	}
	if _, err := restarted.AuthorizePromotion(ctx, promotion(), signedPromotion(t, o2, 2)); err == nil {
		t.Fatal("revoked key accepted after restart")
	}
}

type historyVoter struct {
	pb.UnimplementedConsensusHistoryServiceServer
	history *pb.ConsensusHistory
}

func (v *historyVoter) GetConsensusHistory(context.Context, *pb.GetConsensusHistoryRequest) (*pb.ConsensusHistory, error) {
	return v.history, nil
}

func startHistoryVoter(t *testing.T, updates ...*pb.UpdateConsensusParamsCmd) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterConsensusHistoryServiceServer(srv, &historyVoter{history: &pb.ConsensusHistory{
		NetworkId: followNetwork, GenesisSnapshotId: followGenesis, Updates: updates, CurrentEpoch: uint64(len(updates)),
	}})
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)
	return ln.Addr().String()
}

func TestAuthorityFollowerRetriesUnauthenticatedHistory(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dir := t.TempDir()
	a, b, c := followSigner(t), followSigner(t), followSigner(t)
	first := followRotation(t, a, 0, b)
	f := newFollower(t, dir, 0, a, &fakeHistory{updates: []*pb.UpdateConsensusParamsCmd{first}})
	if err := f.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	conflict := followRotation(t, a, 0, c)
	conflict.AuthorityJws = ""
	bad := Peer{ID: "bad", GRPCAddr: startHistoryVoter(t, conflict)}
	good := Peer{ID: "good", GRPCAddr: startHistoryVoter(t, first, followRotation(t, b, 1, c))}
	connect := func(peers ...Peer) *AuthorityFollower {
		client, err := New(Config{Peers: peers})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(client.Close)
		follower, err := NewAuthorityFollower(client, f.cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		return follower
	}
	onlyBad := connect(bad)
	if err := onlyBad.Refresh(ctx); err == nil || errors.Is(err, authority.ErrAuthorityFork) {
		t.Fatalf("unsigned alternative history: %v", err)
	}
	if _, err := onlyBad.AuthorizePromotion(ctx, promotion(), signedPromotion(t, b, 1)); err != nil {
		t.Fatalf("valid promotion blocked: %v", err)
	}
	restarted := connect(bad, good)
	if epoch, _, fork := restarted.Current(); epoch != 1 || fork != "" {
		t.Fatalf("unverified fork persisted: epoch %d, fork %q", epoch, fork)
	}
	if err := restarted.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if epoch, _, fork := restarted.Current(); epoch != 2 || fork != "" {
		t.Fatalf("did not follow the next voter: epoch %d, fork %q", epoch, fork)
	}
	// Even when another peer has the original chain, a signed fork
	// must immediately stop the follower and survive restart.
	competing := Peer{ID: "competing", GRPCAddr: startHistoryVoter(t, followRotation(t, a, 0, c))}
	if err := connect(competing, good).Refresh(ctx); !errors.Is(err, authority.ErrAuthorityFork) {
		t.Fatalf("verified fork retried away: %v", err)
	}
	if _, _, fork := connect(good).Current(); fork == "" {
		t.Fatal("verified fork not persisted")
	}
}
