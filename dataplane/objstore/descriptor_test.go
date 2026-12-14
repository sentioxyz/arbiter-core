package objstore

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestDescriptorOnlyAcceptsExpectedBase(t *testing.T) {
	e := staticEndpoint(testBucket(t), Credentials{})
	const base = "20261015T000000Z-full"
	static := "S3(" + literal(e.bucket.BackupURL(7, base)) + ")"
	legacy := s3Endpoint(e.bucket.BackupURL(7, base), Credentials{AccessKeyID: "old-key", SecretAccessKey: "a'b\\c+/="})
	prefix := strings.TrimSuffix(static, ")")
	named := "S3(si_backup_1794882072_0123456789abcdef, 'owner-7/" + base + "/')"
	element := func(ref string) string { return "<base_backup>" + ref + "</base_backup>" }
	config := func(inner string) string { return "<config>" + inner + "<contents/></config>" }
	for i, tc := range []struct {
		blob, base string
		valid      bool
	}{
		{config(""), "", true},
		{config(""), base, true},
		{config(element(static)), base, true},
		{config(element(legacy)), base, true},
		{config(element(legacy)), "", false},
		{config(element(strings.Replace(legacy, e.bucket.URL(), "https://other.invalid/bucket", 1))), base, false},
		{config(element(strings.Replace(legacy, "owner-7", "owner-8", 1))), base, false},
		{config(element(strings.Replace(legacy, "-full", "-incr", 1))), base, false},
		{config(element(prefix + ", 'key')")), base, false},
		{config(element(prefix + ", 'key', 'secret', 'extra')")), base, false},
		{config(element(prefix + ", 'key', concat('s','e'))")), base, false},
		{config(element(prefix + ", 'key', 'secret\\')")), base, false},
		{config(element(legacy + " trailing")), base, false},
		{config(element(named)), base, true},
		{config(element(static)), "", false},
		{config(element("")), base, false},
		{config(element(static) + element(static)), base, false},
		{config(element(strings.Replace(static, e.bucket.URL(), "https://other.invalid/bucket", 1))), base, false},
		{config(element(strings.Replace(named, "owner-7", "owner-8", 1))), base, false},
		{config(element(strings.Replace(named, "si_backup_", "other_", 1))), base, false},
		{config(element(strings.Replace(static, "-full", "-incr", 1))), base, false},
		{config("<other>" + element(static) + "</other>"), base, false},
		{config("<base_backup attr='1'>" + static + "</base_backup>"), base, false},
		{config("<base_backup>" + static + "<other/></base_backup>"), base, false},
		{config("") + config(""), "", false},
		{"", "", false},
		{"<config>", "", false},
		{"<config/>", "", false},
		{"<!DOCTYPE config>" + config(""), "", false},
	} {
		if err := e.validateDescriptor(tc.blob, 7, tc.base); (err == nil) != tc.valid {
			t.Errorf("descriptor case %d, base %q: got %v, want valid=%t", i, tc.base, err, tc.valid)
		}
	}
}

func TestIndexRejectsInvalidBase(t *testing.T) {
	for _, tc := range []struct {
		name, base string
		kind       BackupKind
	}{
		{"20261016T000000Z-full", "20261015T000000Z-full", BackupFull},
		{"20261016T000000Z-full", "", BackupIncremental},
		{"20261016T000000Z-incr", "", BackupFull},
		{"20261016T000000Z-incr", "", BackupIncremental},
		{"20261016T000000Z-incr", "20261017T000000Z-full", BackupIncremental},
		{"20261016T000000Z-incr", "20261015T000000Z-incr", BackupIncremental},
		{"20261016T000000Z-incr", "../owner-8/20261015T000000Z-full", BackupIncremental},
		{"20261016T000000Z-incr", "20261015T000000Z-full/", BackupIncremental},
	} {
		idx := BackupIndex{Format: BackupIndexFormat, OwnerIndexerID: 7, Name: tc.name, Kind: tc.kind, Base: tc.base, ChainLength: 2}
		blob, err := json.Marshal(idx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := decodeIndex(tc.name+IndexSuffix, 7, blob); err == nil {
			t.Errorf("accepted invalid index %+v", idx)
		}
	}
}
