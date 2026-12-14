package sources

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
)

// TestRestoreConfigNeverPrintsItsKeys: neither the access key id nor the
// secret of the member's restore key appears in any rendering of the config
// or of the source (fmt verbs, slog text and JSON), nor in the error of a
// failed restore, also when the server's message echoes the statement that
// carried the key (S3-B K16: keys only through the environment, never
// printed or logged).
func TestRestoreConfigNeverPrintsItsKeys(t *testing.T) {
	const id, secret = "AKIDMEMBERRESTORE0001", "member-restore-secret-0001"
	cfg := RestoreConfig{Endpoint: "http://si-minio:9000", Bucket: "si-replica", AccessKeyID: id, Secret: secret}
	source := NewRestore(nil, cfg, 7)
	var rendered []string
	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		rendered = append(rendered,
			fmt.Sprintf(verb, cfg), fmt.Sprintf(verb, &cfg), fmt.Sprintf(verb, source),
			fmt.Sprintf(verb, []any{cfg}), fmt.Sprintf(verb, struct{ R RestoreConfig }{cfg}))
	}
	for _, handler := range []func(*bytes.Buffer) slog.Handler{
		func(b *bytes.Buffer) slog.Handler { return slog.NewTextHandler(b, nil) },
		func(b *bytes.Buffer) slog.Handler { return slog.NewJSONHandler(b, nil) },
	} {
		var b bytes.Buffer
		slog.New(handler(&b)).Info("restore", "config", cfg, "source", source)
		rendered = append(rendered, b.String())
	}
	// A failed restore: the endpoint has no scheme, so the bucket is refused
	// before any statement; the error names the bucket and never the keys.
	bad := NewRestore(nil, RestoreConfig{Endpoint: "si-minio:9000", Bucket: "si-replica", AccessKeyID: id, Secret: secret}, 7)
	res := bad.Fetch(context.Background(), Need{TableKey: "dex.swaps", Table: "dex__swaps", PartitionID: "p_2026", PartPhysHash: "4adff322bb8fd41ea3d90f10b04424fb", RowCount: 3},
		pullSchema(), Scratch{Database: "hg_rstage", Table: "member-a_0011aabb_8"})
	if res.Outcome != OutcomeRefused || res.Err == nil || !strings.Contains(res.Err.Error(), "si-minio:9000/si-replica") {
		t.Fatalf("Fetch with a bad endpoint = %+v, want refused naming the bucket", res)
	}
	rendered = append(rendered, res.Err.Error(), fmt.Sprintf("%+v", res))
	// A server message that echoes the statement (as a syntax error does):
	// the index read and then the RESTORE fail with the statement in their
	// text, and the error carries neither part of the key. The index row is
	// what s3() answers: _file is the object's base name.
	echo := func(query string) error {
		return &clickhouse.Exception{Code: 62, Name: "SYNTAX_ERROR", Message: "Syntax error: failed at position 1 (" + query + ")"}
	}
	index := `{"format":"si-backup-index-v1","owner_indexer_id":7,"name":"20261015T000000Z-full","kind":"full","chain_length":1,` +
		`"tables":[{"physical_table":"dex__swaps","incarnation_seq":0,"parts":[{"name":"p_1_1_0","partition_id":"p_2026","phys_hash":"4adff322bb8fd41ea3d90f10b04424fb","rows":3}]}]}`
	for _, conn := range []*fakeConn{
		{rows: func(query string, _ []any) ([][]any, error) { return nil, echo(query) }},
		{
			rows: func(query string, _ []any) ([][]any, error) {
				if strings.Contains(query, "/.backup'") {
					return [][]any{{"<config><contents/></config>"}}, nil
				}
				return [][]any{{"20261015T000000Z-full.index.json", index}}, nil
			},
			exec: func(query string) error {
				if strings.HasPrefix(query, "RESTORE ") {
					return echo(query)
				}
				return nil
			},
		},
	} {
		echoed := NewRestore(conn, cfg, 7).Fetch(context.Background(), Need{TableKey: "dex.swaps", Table: "dex__swaps", PartitionID: "p_2026", PartPhysHash: "4adff322bb8fd41ea3d90f10b04424fb", RowCount: 3},
			pullSchema(), Scratch{Database: "hg_rstage", Table: "member-a_0011aabb_9"})
		if echoed.Outcome != OutcomeRefused || echoed.Err == nil || !strings.Contains(echoed.Err.Error(), "Syntax error") {
			t.Fatalf("Fetch with an echoing server = %+v, want refused with the server's message", echoed)
		}
		var exception *clickhouse.Exception
		if errors.As(echoed.Err, &exception) {
			t.Fatalf("the scrubbed error still unwraps to the server's message: %v", exception)
		}
		rendered = append(rendered, echoed.Err.Error(), fmt.Sprintf("%+v", echoed))
		if !strings.Contains(echoed.Err.Error(), "'[redacted]'") {
			t.Fatalf("the scrubbed error %q shows no [redacted] key", echoed.Err)
		}
	}
	for _, r := range rendered {
		if strings.Contains(r, id) || strings.Contains(r, secret) {
			t.Fatalf("a rendering leaks the restore key: %s", r)
		}
	}
	if !strings.Contains(rendered[0], "si-minio:9000") || !strings.Contains(rendered[0], "si-replica") {
		t.Fatalf("the config renders as %q, want the endpoint and the bucket", rendered[0])
	}
	if source.Name() != "restore" {
		t.Fatalf("Name = %q, want restore", source.Name())
	}
}

// hungRestoreConn is a fakeConn whose RESTORE never answers until its
// context ends, as a RESTORE stalled on the object store does.
type hungRestoreConn struct{ fakeConn }

func (c *hungRestoreConn) Exec(ctx context.Context, query string, args ...any) error {
	if strings.HasPrefix(query, "RESTORE ") {
		c.record("exec", query)
		<-ctx.Done()
		return ctx.Err()
	}
	return c.fakeConn.Exec(ctx, query, args...)
}

// TestRestoreHungRestoreEndsAtTheCallerDeadline: the RESTORE runs under the
// caller's context, so the installer's per-fetch deadline
// (install.Config.FetchTimeout) ends a RESTORE that hangs: Fetch returns
// refused and still drops its restore target.
func TestRestoreHungRestoreEndsAtTheCallerDeadline(t *testing.T) {
	index := `{"format":"si-backup-index-v1","owner_indexer_id":7,"name":"20261015T000000Z-full","kind":"full","chain_length":1,` +
		`"tables":[{"physical_table":"dex__swaps","incarnation_seq":0,"parts":[{"name":"p_1_1_0","partition_id":"p_2026","phys_hash":"4adff322bb8fd41ea3d90f10b04424fb","rows":3}]}]}`
	conn := &hungRestoreConn{fakeConn{rows: func(query string, _ []any) ([][]any, error) {
		if strings.Contains(query, "/.backup'") {
			return [][]any{{"<config><contents/></config>"}}, nil
		}
		return [][]any{{"20261015T000000Z-full.index.json", index}}, nil
	}}}
	cfg := RestoreConfig{Endpoint: "http://si-minio:9000", Bucket: "si-replica", AccessKeyID: "AKIDHUNGRESTORE0001", Secret: "hung-restore-secret-0001"}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	done := make(chan Result, 1)
	go func() {
		done <- NewRestore(conn, cfg, 7).Fetch(ctx, Need{TableKey: "dex.swaps", Table: "dex__swaps", PartitionID: "p_2026", PartPhysHash: "4adff322bb8fd41ea3d90f10b04424fb", RowCount: 3},
			pullSchema(), Scratch{Database: "hg_rstage", Table: "member-a_0011aabb_9"})
	}()
	var res Result
	select {
	case res = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Fetch did not return after its context's deadline with the RESTORE hung")
	}
	if res.Outcome != OutcomeRefused || !errors.Is(res.Err, context.DeadlineExceeded) {
		t.Fatalf("Fetch = %+v, want refused with the deadline", res)
	}
	if len(conn.matching("exec RESTORE ")) != 1 {
		t.Fatalf("statements = %q, want one RESTORE", conn.all())
	}
	drops := conn.matching("exec DROP TABLE IF EXISTS `hg_rstage`.`member-a_0011aabb_9_r`")
	if len(drops) != 2 {
		t.Fatalf("restore target drops = %q, want one before and one after the RESTORE", drops)
	}
}

func TestRestoreRequiresTrustedTargetAndDescriptor(t *testing.T) {
	cfg := RestoreConfig{Endpoint: "http://si-minio:9000", Bucket: "si-replica", AccessKeyID: "test-key", Secret: "test-secret"}
	scratch := Scratch{Database: "hg_rstage", Table: "member_1"}
	for _, tc := range []string{"create failed", "missing descriptor", "malformed descriptor", "unexpected base", "nested base", "valid"} {
		t.Run(tc, func(t *testing.T) {
			conn := indexOnlyConn()
			normal := conn.rows
			conn.rows = func(query string, args []any) ([][]any, error) {
				switch {
				case strings.Contains(query, ".index.json") && tc == "nested base":
					idx := strings.Replace(credentialsIndex, "20261015T000000Z-full", "20261016T000000Z-incr", 1)
					idx = strings.Replace(idx, `"kind":"full","chain_length":1`, `"kind":"incr","chain_length":2,"base":"20261015T000000Z-full"`, 1)
					return [][]any{{"20261016T000000Z-incr.index.json", idx}}, nil
				case strings.Contains(query, "-full/.backup'"):
					switch tc {
					case "missing descriptor":
						return nil, nil
					case "malformed descriptor":
						return [][]any{{"<config>"}}, nil
					case "unexpected base", "nested base":
						return [][]any{{"<config><base_backup>S3('https://unexpected.invalid/')</base_backup><contents/></config>"}}, nil
					}
				}
				return normal(query, args)
			}
			conn.exec = func(q string) error {
				if tc == "create failed" && strings.HasPrefix(q, "CREATE TABLE ") {
					return errors.New("no table")
				}
				return nil
			}
			res := NewRestore(conn, cfg, 7).Fetch(context.Background(), credentialsNeed(), pullSchema(), scratch)
			restores := conn.matching("exec RESTORE ")
			if tc != "valid" {
				if res.Outcome != OutcomeRefused || len(restores) != 0 {
					t.Fatalf("unexpected result %+v, statements %v", res, conn.all())
				}
				return
			}
			statements := strings.Join(conn.all(), "\n")
			create := strings.Index(statements, "exec CREATE TABLE "+(Scratch{Database: scratch.Database, Table: scratch.Table + "_r"}).qualified()+" AS "+scratch.qualified())
			if create < 0 || len(restores) != 1 || create > strings.Index(statements, restores[0]) || !strings.Contains(restores[0], "create_table = 'must-exist', base_backup = Null") {
				t.Fatalf("expected pre-created restore target and pinned base: %s", statements)
			}
		})
	}
}
