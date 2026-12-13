package ddl

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/housegate/housegate/pkg/lthash"
	"github.com/housegate/housegate/pkg/replay/payloadexec"
)

func collidingSchemas() []payloadexec.TableSchema {
	return []payloadexec.TableSchema{
		{TableID: "a.b__c", Columns: []lthash.Column{{Name: "v", Type: "UInt64"}}},
		{TableID: "a__b.c", Columns: []lthash.Column{{Name: "v", Type: "UInt64"}}},
	}
}

func TestValidatePhysicalTableNamesRejectsNonInjectiveMapping(t *testing.T) {
	err := ValidatePhysicalTableNames(collidingSchemas())
	if !errors.Is(err, ErrPhysicalTableNameCollision) {
		t.Fatalf("err = %v, want ErrPhysicalTableNameCollision", err)
	}
	for _, want := range []string{"a.b__c", "a__b.c", "a__b__c"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("collision error %q missing %q", err, want)
		}
	}
	if err := ValidatePhysicalTableNames([]payloadexec.TableSchema{{TableID: "a.b"}, {TableID: "a.c"}}); err != nil {
		t.Fatalf("injective schema set rejected: %v", err)
	}
}

func TestEnsureProtocolTablesRejectsCollisionEvenWhenModeOff(t *testing.T) {
	err := EnsureProtocolTables(context.Background(), nil, goldenPinned(), collidingSchemas(), ModeOff, nil)
	if !errors.Is(err, ErrPhysicalTableNameCollision) {
		t.Fatalf("err = %v, want collision before mode/DDL handling", err)
	}
}

func TestUnsafeKeeperSegmentRejectedBeforeSQL(t *testing.T) {
	for _, id := range []string{"", "db.a/b", "a/b.c", "db.t\x00", "d\nb.t", "db.t\x7f", "db.\u0085", "db.\xff", "db.{shard}", "db.a\\b"} {
		t.Run(id, func(t *testing.T) {
			schema := goldenSchema()
			schema.TableID = id
			p := goldenPinned()
			conn := &keeperFakeConn{}
			if err := ValidatePhysicalTableNames([]payloadexec.TableSchema{schema}); err == nil {
				t.Fatal("unsafe path passed startup validation")
			}
			if _, err := ReplicaIsActive(t.Context(), conn, p, id, p.NodeID); err == nil {
				t.Fatal("accepted unsafe table in replica status")
			}
			if _, err := ReplicaIsActive(t.Context(), conn, p, "db.t", id); err == nil {
				t.Fatal("accepted unsafe replica in replica status")
			}
			for _, scope := range []KeeperScope{{}, {IncarnationSeq: 1, Scoped: true}} {
				if path := ZooKeeperPathFor(p.KeeperShardID, id, scope); path != "" {
					t.Fatalf("rendered unsafe path %q", path)
				}
				if err := EnsureTableFor(t.Context(), conn, p, schema, scope, ModeCreateAndVerify); err == nil {
					t.Fatal("accepted unsafe create")
				}
				if err := DropTableFor(t.Context(), conn, p, id, scope); err == nil {
					t.Fatal("accepted unsafe drop")
				}
				if _, err := KeeperReplicasAt(t.Context(), conn, p.KeeperShardID, id, scope); err == nil {
					t.Fatal("accepted unsafe replica listing")
				}
				if err := DropReplicaAt(t.Context(), conn, p.KeeperShardID, id, scope, p.NodeID); err == nil {
					t.Fatal("accepted unsafe replica drop")
				}
			}
			if len(conn.calls) != 0 {
				t.Fatalf("issued SQL on invalid path: %q", conn.calls)
			}
		})
	}
}
