package tableadmission

import (
	"regexp"
	"strings"
)

// RulesV4 retains v3's types and partition grammar, excludes NUL from
// schema fields, and restricts both components of a table
// key to the on-chain identifier alphabet and length. Keep this rule frozen:
// changing an AddTable verdict requires another consensus version.
const RulesV4 uint32 = 4

const RefusedInvalidIdentifier RefusedCode = "invalid_identifier"

var identifierV4 = regexp.MustCompile("^[A-Za-z0-9_-]{1,64}$")

// IDRefusal runs before the previous-incarnation and schema checks. Dots
// retain their original refusal code and detail in every version.
func IDRefusal(rulesParam uint32, databaseID, tableID string) *Refusal {
	if refusal := DottedIDRefusalV1(databaseID, tableID); refusal != nil {
		return refusal
	}
	if rulesParam >= RulesV4 && (!identifierV4.MatchString(databaseID) || !identifierV4.MatchString(tableID)) {
		return &Refusal{RefusedInvalidIdentifier, "database id and table id must each match ^[A-Za-z0-9_-]{1,64}$"}
	}
	return nil
}

// AdmitDeclaredSchemaV4 also checks the joined key so callers judging a
// schema directly cannot bypass the component check.
func AdmitDeclaredSchemaV4(networkID, key, hash, schemaJSON string) *Refusal {
	databaseID, tableID, _ := strings.Cut(key, ".")
	if refusal := IDRefusal(RulesV4, databaseID, tableID); refusal != nil {
		return refusal
	}
	return admitDeclaredSchemaV2With(networkID, key, hash, schemaJSON, func(schema declaredSchemaV1) *Refusal {
		// The schema hash uses NUL as a field separator. The ID and type
		// allowlists already exclude it; check the other decoded fields too.
		for _, col := range schema.Columns {
			if strings.ContainsRune(col.Name, 0) {
				return &Refusal{RefusedColumnName, "column name contains NUL"}
			}
		}
		if strings.ContainsRune(schema.PartitionBy, 0) {
			return &Refusal{RefusedPartitionFreeze, "partition_by contains NUL"}
		}
		return partitionRefusalV3(schema)
	})
}
