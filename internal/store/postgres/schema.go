package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

type schemaRequirements struct {
	tables      []string
	columns     []requiredColumn
	uniques     []requiredUnique
	foreignKeys []requiredForeignKey
	indexes     []requiredIndex
}

type requiredColumn struct {
	table  string
	column string
}

type requiredUnique struct {
	table   string
	columns string
}

type requiredForeignKey struct {
	table           string
	column          string
	referencedTable string
	referencedCol   string
}

type requiredIndex struct {
	table string
	name  string
}

var currentSchemaRequirements = schemaRequirements{
	tables: []string{"endpoints", "check_results", "state_transitions"},
	columns: []requiredColumn{
		{table: "endpoints", column: "lease_owner"},
		{table: "endpoints", column: "lease_token"},
		{table: "endpoints", column: "lease_until"},
		{table: "endpoints", column: "next_check_at"},
		{table: "endpoints", column: "enabled"},
	},
	uniques: []requiredUnique{
		{table: "endpoints", columns: "normalized_url"},
		{table: "check_results", columns: "endpoint_id,scheduled_for"},
	},
	foreignKeys: []requiredForeignKey{
		{table: "check_results", column: "endpoint_id", referencedTable: "endpoints", referencedCol: "id"},
		{table: "state_transitions", column: "endpoint_id", referencedTable: "endpoints", referencedCol: "id"},
	},
	indexes: []requiredIndex{
		{table: "endpoints", name: "endpoints_due_idx"},
		{table: "check_results", name: "check_results_history_idx"},
		{table: "state_transitions", name: "state_transitions_history_idx"},
	},
}

// VerifySchema confirms that all prerequisite objects exist in the active
// current_schema. It never creates or alters database objects.
func (r *Repository) VerifySchema(ctx context.Context) error {
	missing, err := inspectRequiredSchema(ctx, r.db, currentSchemaRequirements)
	if err != nil {
		return fmt.Errorf("inspect prerequisite database schema: %w", err)
	}
	if len(missing) != 0 {
		return fmt.Errorf("prerequisite database schema: missing %s", strings.Join(missing, ", "))
	}
	return nil
}

func inspectRequiredSchema(ctx context.Context, db *sql.DB, requirements schemaRequirements) ([]string, error) {
	var schema sql.NullString
	if err := db.QueryRowContext(ctx, `SELECT current_schema()`).Scan(&schema); err != nil {
		return nil, fmt.Errorf("determine current schema: %w", err)
	}
	if !schema.Valid || schema.String == "" {
		return nil, fmt.Errorf("determine current schema: current_schema() returned no active schema")
	}

	missing := make([]string, 0)
	for _, table := range requirements.tables {
		exists, err := catalogExists(ctx, db, `
			SELECT EXISTS (
				SELECT 1
				FROM pg_catalog.pg_class AS relation
				JOIN pg_catalog.pg_namespace AS namespace
				  ON namespace.oid = relation.relnamespace
				WHERE namespace.nspname = $1
				  AND relation.relname = $2
				  AND relation.relkind IN ('r', 'p')
			)`, schema.String, table)
		if err != nil {
			return nil, fmt.Errorf("inspect table %s: %w", table, err)
		}
		if !exists {
			missing = append(missing, "table "+table)
		}
	}

	for _, column := range requirements.columns {
		exists, err := catalogExists(ctx, db, `
			SELECT EXISTS (
				SELECT 1
				FROM pg_catalog.pg_attribute AS attribute
				JOIN pg_catalog.pg_class AS relation
				  ON relation.oid = attribute.attrelid
				JOIN pg_catalog.pg_namespace AS namespace
				  ON namespace.oid = relation.relnamespace
				WHERE namespace.nspname = $1
				  AND relation.relname = $2
				  AND attribute.attname = $3
				  AND attribute.attnum > 0
				  AND NOT attribute.attisdropped
			)`, schema.String, column.table, column.column)
		if err != nil {
			return nil, fmt.Errorf("inspect column %s.%s: %w", column.table, column.column, err)
		}
		if !exists {
			missing = append(missing, "column "+column.table+"."+column.column)
		}
	}

	for _, unique := range requirements.uniques {
		exists, err := catalogExists(ctx, db, `
			SELECT EXISTS (
				SELECT 1
				FROM pg_catalog.pg_constraint AS constraint_record
				JOIN pg_catalog.pg_class AS relation
				  ON relation.oid = constraint_record.conrelid
				JOIN pg_catalog.pg_namespace AS namespace
				  ON namespace.oid = relation.relnamespace
				WHERE namespace.nspname = $1
				  AND relation.relname = $2
				  AND constraint_record.contype = 'u'
				  AND (
					SELECT string_agg(attribute.attname, ',' ORDER BY key_column.ordinality)
					FROM unnest(constraint_record.conkey) WITH ORDINALITY AS key_column(attnum, ordinality)
					JOIN pg_catalog.pg_attribute AS attribute
					  ON attribute.attrelid = constraint_record.conrelid
					 AND attribute.attnum = key_column.attnum
				  ) = $3
			)`, schema.String, unique.table, unique.columns)
		if err != nil {
			return nil, fmt.Errorf("inspect unique constraint %s.%s: %w", unique.table, unique.columns, err)
		}
		if !exists {
			columns := strings.Split(unique.columns, ",")
			for index := range columns {
				columns[index] = unique.table + "." + columns[index]
			}
			missing = append(missing, "unique constraint "+strings.Join(columns, ","))
		}
	}

	for _, foreignKey := range requirements.foreignKeys {
		exists, err := catalogExists(ctx, db, `
			SELECT EXISTS (
				SELECT 1
				FROM pg_catalog.pg_constraint AS constraint_record
				JOIN pg_catalog.pg_class AS source_relation
				  ON source_relation.oid = constraint_record.conrelid
				JOIN pg_catalog.pg_namespace AS source_namespace
				  ON source_namespace.oid = source_relation.relnamespace
				JOIN pg_catalog.pg_attribute AS source_attribute
				  ON source_attribute.attrelid = constraint_record.conrelid
				 AND source_attribute.attnum = constraint_record.conkey[1]
				JOIN pg_catalog.pg_class AS target_relation
				  ON target_relation.oid = constraint_record.confrelid
				JOIN pg_catalog.pg_namespace AS target_namespace
				  ON target_namespace.oid = target_relation.relnamespace
				JOIN pg_catalog.pg_attribute AS target_attribute
				  ON target_attribute.attrelid = constraint_record.confrelid
				 AND target_attribute.attnum = constraint_record.confkey[1]
				WHERE source_namespace.nspname = $1
				  AND target_namespace.nspname = $1
				  AND source_relation.relname = $2
				  AND source_attribute.attname = $3
				  AND target_relation.relname = $4
				  AND target_attribute.attname = $5
				  AND constraint_record.contype = 'f'
				  AND constraint_record.confdeltype = 'c'
				  AND cardinality(constraint_record.conkey) = 1
				  AND cardinality(constraint_record.confkey) = 1
			)`, schema.String, foreignKey.table, foreignKey.column, foreignKey.referencedTable, foreignKey.referencedCol)
		if err != nil {
			return nil, fmt.Errorf("inspect cascade foreign key %s.%s: %w", foreignKey.table, foreignKey.column, err)
		}
		if !exists {
			missing = append(missing, "foreign key "+foreignKey.table+"."+foreignKey.column+" ON DELETE CASCADE")
		}
	}

	for _, index := range requirements.indexes {
		exists, err := catalogExists(ctx, db, `
			SELECT EXISTS (
				SELECT 1
				FROM pg_catalog.pg_index AS index_record
				JOIN pg_catalog.pg_class AS index_relation
				  ON index_relation.oid = index_record.indexrelid
				JOIN pg_catalog.pg_namespace AS index_namespace
				  ON index_namespace.oid = index_relation.relnamespace
				JOIN pg_catalog.pg_class AS table_relation
				  ON table_relation.oid = index_record.indrelid
				JOIN pg_catalog.pg_namespace AS table_namespace
				  ON table_namespace.oid = table_relation.relnamespace
				WHERE index_namespace.nspname = $1
				  AND table_namespace.nspname = $1
				  AND table_relation.relname = $2
				  AND index_relation.relname = $3
				  AND index_relation.relkind = 'i'
				  AND index_record.indisvalid
				  AND index_record.indisready
			)`, schema.String, index.table, index.name)
		if err != nil {
			return nil, fmt.Errorf("inspect index %s: %w", index.name, err)
		}
		if !exists {
			missing = append(missing, "index "+index.name)
		}
	}

	return missing, nil
}

func catalogExists(ctx context.Context, db *sql.DB, query string, args ...any) (bool, error) {
	var exists bool
	if err := db.QueryRowContext(ctx, query, args...).Scan(&exists); err != nil {
		return false, err
	}
	return exists, nil
}
