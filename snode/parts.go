package snode

import (
	"context"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/sentioxyz/arbiter-core/dataplane/chparts"
	"github.com/sentioxyz/arbiter-core/dataplane/ddl"
)

// partInfo is one active part as system.parts lists it (dataplane/chparts,
// shared with the stage-3 restore-and-gate library).
type partInfo = chparts.Part

func activeParts(ctx context.Context, conn clickhouse.Conn, db, table string) ([]partInfo, error) {
	return chparts.ActiveParts(ctx, conn, db, table)
}

// partsWithRows drops the active parts that hold no rows. hg_safe can show
// such a part as active: ClickHouse 26.8's REPLACE PARTITION leaves an empty
// part covering the replaced block range, which a restart loads as active
// until remove_empty_parts retires it (about a minute), and an ATTACH
// PARTITION FROM in that window copies it into the shadow, from where REPLACE
// publishes it again; DROP PART leaves the same marker on any version. It holds
// no rows, so it is no part of the partition's content or of its acknowledged
// inventory, and an inventory that named it would report it missing once
// ClickHouse retires it.
func partsWithRows(parts []partInfo) []partInfo {
	out := make([]partInfo, 0, len(parts))
	for _, p := range parts {
		if p.Rows > 0 {
			out = append(out, p)
		}
	}
	return out
}

func diffParts(before, after []partInfo) []partInfo {
	seen := make(map[string]bool, len(before))
	for _, p := range before {
		seen[p.Name] = true
	}
	var out []partInfo
	for _, p := range after {
		// DROP PART may briefly expose an active zero-row covering marker.
		// It is cleanup metadata, never a statement candidate.
		if p.Rows > 0 && !seen[p.Name] {
			out = append(out, p)
		}
	}
	return out
}

func (r *Role) scanPartRowIDs(ctx context.Context, table, partName string) ([]string, error) {
	rows, err := r.d.Conn.Query(
		ctx,
		"SELECT _hg_row_id FROM "+ddl.QualifiedName(r.cfg.UnsafeDatabase, table)+" WHERE _part = @part",
		clickhouse.Named("part", partName),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var rowID string
		if err := rows.Scan(&rowID); err != nil {
			return nil, err
		}
		out = append(out, rowID)
	}
	return out, rows.Err()
}

// CHTableName maps a logical storage-integrity table id to its physical
// ClickHouse table name; consumers must use this instead of copying the rule.
func CHTableName(tableID string) string {
	return ddl.CHTableName(tableID)
}
