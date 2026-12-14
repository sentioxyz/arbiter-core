package tableadmission

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/housegate/housegate/pkg/lthash"
)

func TestAdmissionRulesV4Identifiers(t *testing.T) {
	want := Refusal{RefusedInvalidIdentifier, "database id and table id must each match ^[A-Za-z0-9_-]{1,64}$"}
	for _, id := range []string{"", "x/y", "a b", "a\n", "a\x00", "a\\b", "a`b", "é", strings.Repeat("x", 65)} {
		for _, pair := range [][2]string{{id, "t"}, {"db", id}} {
			for _, v := range []uint32{0, RulesV1, RulesV2, RulesV3} {
				if got := IDRefusal(v, pair[0], pair[1]); got != nil {
					t.Fatalf("v%d changed its verdict for %q: %+v", v, pair, got)
				}
			}
			if got := IDRefusal(RulesV4, pair[0], pair[1]); got == nil || *got != want {
				t.Fatalf("v4 %q: got %+v, want %+v", pair, got, want)
			}
		}
	}
	if got := IDRefusal(RulesV4, "a.b", "c"); got == nil || *got != *DottedIDRefusalV1("a.b", "c") {
		t.Fatalf("dotted id refusal changed: %+v", got)
	}
	for _, id := range []string{"0", "-", "_", "aB-2_3", strings.Repeat("x", 64)} {
		if got := IDRefusal(RulesV4, id, id); got != nil {
			t.Fatalf("v4 %q: %+v", id, got)
		}
	}
}

func TestAdmissionRulesV4SchemaDispatch(t *testing.T) {
	for key, valid := range map[string]bool{"db.t": true, "a-0.b_1": true, "a/b.t": false, "db.t\n": false, "db": false, "db.t.z": false} {
		quoted, err := json.Marshal(key)
		if err != nil {
			t.Fatal(err)
		}
		js := `{"table_id":` + string(quoted) + `,"partition_by":"v","columns":[{"name":"v","type":"UInt64"}]}`
		h := rulesHash(t, key, "v", lthash.Column{Name: "v", Type: "UInt64"})
		if got := AdmitDeclaredSchema(RulesV3, rulesNet, key, h, js); got != nil {
			t.Fatalf("v3 schema verdict changed for %q: %+v", key, got)
		}
		if got := AdmitDeclaredSchema(RulesV4, rulesNet, key, h, js); (got == nil) != valid {
			t.Fatalf("v4 schema %q: %+v, want valid=%t", key, got, valid)
		}
	}
}

func TestAdmissionRulesV4ExcludeNULFromHashFields(t *testing.T) {
	const js = `{"table_id":"db.t","partition_by":"a\u0000b","columns":[{"name":"a\u0000b","type":"String"}]}`
	h := rulesHash(t, "db.t", "a\x00b", lthash.Column{Name: "a\x00b", Type: "String"})
	if got := AdmitDeclaredSchema(RulesV3, rulesNet, "db.t", h, js); got != nil {
		t.Fatalf("historical verdict changed: %+v", got)
	}
	if got := AdmitDeclaredSchema(RulesV4, rulesNet, "db.t", h, js); got == nil || got.Code != RefusedColumnName {
		t.Fatalf("column: %+v", got)
	}
	const partition = `{"table_id":"db.t","partition_by":"a\u0000b","columns":[{"name":"a","type":"String"}]}`
	if got := AdmitDeclaredSchema(RulesV4, rulesNet, "db.t", "", partition); got == nil || got.Code != RefusedPartitionFreeze {
		t.Fatalf("partition: %+v", got)
	}
}
