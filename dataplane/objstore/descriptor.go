package objstore

import (
	"context"
	"encoding/xml"
	"errors"
	"io"
	"regexp"
	"strconv"
	"strings"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
)

const maxDescriptorBytes = 64 << 20

var errDescriptor = errors.New("objstore: missing or invalid backup descriptor")

// RestoreInto restores peer data only into a pre-created local table. A
// RESTORE can pin just one level of base, so refuse legacy multi-hop chains.
// The store must forbid overwriting published objects: the checked full
// descriptor must still be the same object when ClickHouse opens it.
func (e Endpoint) RestoreInto(ctx context.Context, conn clickhouse.Conn, owner uint64, name, base, table, clause string, target Scratch) error {
	statement, err := e.checkedRestoreSQL(ctx, conn, owner, name, base, table, clause, target)
	if err != nil {
		return err
	}
	return e.creds.redact(conn.Exec(ctx, statement))
}

// checkedRestoreSQL applies the same descriptor and destination constraints
// before either a synchronous RESTORE or an asynchronous drill.
func (e Endpoint) checkedRestoreSQL(ctx context.Context, conn clickhouse.Conn, owner uint64, name, base, table, clause string, target Scratch) (string, error) {
	if checkBackupName(name) != nil || (strings.HasSuffix(name, "-full") != (base == "")) {
		return "", errDescriptor
	}
	if base != "" && (checkBackupName(base) != nil || !strings.HasSuffix(base, "-full") || base >= name) {
		return "", errDescriptor
	}
	if err := e.checkDescriptor(ctx, conn, owner, name, base); err != nil {
		return "", err
	}
	// Refuse an unexpected base even if the top-level descriptor changes
	// after inspection. Null cannot be opened for reading by ClickHouse.
	pinned := "Null"
	if base != "" {
		if err := e.checkDescriptor(ctx, conn, owner, base, ""); err != nil {
			return "", err
		}
		pinned = e.Backup(owner, base)
	}
	sql := RestoreSQLAt(e, owner, name, "", table, clause, target) +
		" SETTINGS create_table = 'must-exist', base_backup = " + pinned
	return sql, nil
}

func (e Endpoint) checkDescriptor(ctx context.Context, conn clickhouse.Conn, owner uint64, name, base string) error {
	query := "SELECT * FROM " + s3Function(e.bucket.BackupURL(owner, name)+".backup", e.creds, "RawBLOB") +
		" WHERE _size <= " + strconv.Itoa(maxDescriptorBytes)
	rows, err := conn.Query(clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{
		"max_result_bytes": maxDescriptorBytes, "result_overflow_mode": "throw",
	})), query)
	if err != nil {
		return e.creds.redact(err)
	}
	defer rows.Close()
	var blob string
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return e.creds.redact(err)
		}
		return errDescriptor
	}
	if err := rows.Scan(&blob); err != nil {
		return e.creds.redact(err)
	}
	if rows.Next() {
		return errDescriptor
	}
	if err := rows.Err(); err != nil {
		return e.creds.redact(err)
	}
	return e.validateDescriptor(blob, owner, base)
}

// Only accept the base references written by ClickHouse for this exact
// bucket and owner. Never render the XML, which may contain credentials.
// An incremental with no reused files has no base_backup element.
func (e Endpoint) validateDescriptor(blob string, owner uint64, base string) error {
	if len(blob) > maxDescriptorBytes {
		return errDescriptor
	}
	d := xml.NewDecoder(strings.NewReader(blob))
	var depth int
	var root, seenBase, contents bool
	for {
		token, err := d.Token()
		if err == io.EOF && root && contents && depth == 0 {
			return nil
		}
		if err != nil {
			return errDescriptor
		}
		switch t := token.(type) {
		case xml.StartElement:
			if len(t.Attr) != 0 || t.Name.Space != "" || depth >= 16 {
				return errDescriptor
			}
			switch {
			case depth == 0:
				if root || t.Name.Local != "config" {
					return errDescriptor
				}
				root = true
			case t.Name.Local == "base_backup":
				if depth != 1 || seenBase || base == "" {
					return errDescriptor
				}
				seenBase = true
				data, err := d.Token()
				text, ok := data.(xml.CharData)
				if err != nil || !ok || !e.matchesBase(string(text), owner, base) {
					return errDescriptor
				}
				end, err := d.Token()
				if err != nil || end != t.End() {
					return errDescriptor
				}
				continue
			case depth == 1 && t.Name.Local == "contents":
				contents = true
			}
			depth++
		case xml.EndElement:
			depth--
		case xml.CharData:
			if depth == 0 && strings.TrimSpace(string(t)) != "" {
				return errDescriptor
			}
		default:
			return errDescriptor
		}
	}
}

// Older ClickHouse writers included a static key pair after the base URL.
// Recognize exactly two quoted literals without extracting them. RESTORE
// must always use the local endpoint, never credentials from the descriptor.
var legacyBaseKeys = regexp.MustCompile(`^(, '([^'\\[:cntrl:]]|\\['\\])+'){2}\)$`)

func (e Endpoint) matchesBase(value string, owner uint64, base string) bool {
	if tail, ok := strings.CutPrefix(value, "S3("+literal(e.bucket.BackupURL(owner, base))); ok {
		return tail == ")" || legacyBaseKeys.MatchString(tail)
	}
	// A temporary collection is gone by restore time. It can only name
	// the same owner-relative path; RestoreInto overrides the collection.
	name, tail, ok := strings.Cut(strings.TrimPrefix(value, "S3("), ", ")
	return ok && strings.HasPrefix(value, "S3(") && collectionName.MatchString(name) &&
		tail == literal(OwnerPrefix(owner)+base+"/")+")"
}
