// Copyright (c) 2025 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package trino_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/adbc-drivers/driverbase-go/testutil"
	"github.com/adbc-drivers/driverbase-go/validation"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	trino "github.com/adbc-drivers/trino"
)

// TrinoQuirks implements validation.DriverQuirks for Trino ADBC driver
type TrinoQuirks struct {
	dsn string
	mem *memory.CheckedAllocator
}

func (q *TrinoQuirks) SetupDriver(t *testing.T) driverbase.DriverWithContext {
	q.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
	return trino.NewDriver(q.mem)
}

func (q *TrinoQuirks) TearDownDriver(t *testing.T, _ driverbase.DriverWithContext) {
	q.mem.AssertSize(t, 0)
}

func (q *TrinoQuirks) DatabaseOptions() map[string]string {
	return map[string]string{
		adbc.OptionKeyURI: q.dsn,
	}
}

func (q *TrinoQuirks) CreateSampleTable(tableName string, r arrow.RecordBatch) error {
	// Use standard database/sql to create table directly
	db, err := sql.Open("trino", q.dsn)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, db.Close())
	}()

	// Drop table if it exists first to ensure clean state
	_, err = db.Exec("DROP TABLE IF EXISTS " + tableName)
	if err != nil {
		return fmt.Errorf("failed to drop existing table: %w", err)
	}

	// Build CREATE TABLE statement based on Arrow schema
	var createQuery strings.Builder
	createQuery.WriteString("CREATE TABLE ")
	createQuery.WriteString(tableName)
	createQuery.WriteString(" (")

	schema := r.Schema()
	for i, field := range schema.Fields() {
		if i > 0 {
			createQuery.WriteString(", ")
		}
		createQuery.WriteString(field.Name)
		createQuery.WriteString(" ")

		// Map Arrow types to Trino types
		switch field.Type.ID() {
		case arrow.INT32:
			createQuery.WriteString("INT")
		case arrow.INT64:
			createQuery.WriteString("BIGINT")
		case arrow.STRING:
			createQuery.WriteString("VARCHAR(255)")
		case arrow.FLOAT32:
			createQuery.WriteString("FLOAT")
		case arrow.FLOAT64:
			createQuery.WriteString("DOUBLE")
		case arrow.BOOL:
			createQuery.WriteString("BOOLEAN")
		default:
			createQuery.WriteString("TEXT") // Default fallback
		}

		if !field.Nullable {
			createQuery.WriteString(" NOT NULL")
		}
	}
	createQuery.WriteString(")")

	_, err = db.Exec(createQuery.String())
	if err != nil {
		return fmt.Errorf("failed to create table: %w", err)
	}

	// Insert data from Arrow record
	if r.NumRows() > 0 {
		// Insert each row separately to handle NULL values correctly
		for row := range r.NumRows() {
			var insertQuery strings.Builder
			insertQuery.WriteString("INSERT INTO ")
			insertQuery.WriteString(tableName)
			insertQuery.WriteString(" VALUES (")

			values := make([]any, r.NumCols())
			for col := range r.NumCols() {
				column := r.Column(int(col))
				if column.IsNull(int(row)) {
					values[col] = nil
				} else {
					// Extract value based on column type
					switch arr := column.(type) {
					case *array.Int32:
						values[col] = arr.Value(int(row))
					case *array.Int64:
						values[col] = arr.Value(int(row))
					case *array.String:
						values[col] = arr.Value(int(row))
					case *array.Float32:
						values[col] = arr.Value(int(row))
					case *array.Float64:
						values[col] = arr.Value(int(row))
					case *array.Boolean:
						values[col] = arr.Value(int(row))
					default:
						values[col] = fmt.Sprintf("%v", column)
					}
				}
			}

			// Build placeholders and collect non-null values for prepared statement
			var queryParams []any
			for i, val := range values {
				if i > 0 {
					insertQuery.WriteString(", ")
				}
				if val == nil {
					insertQuery.WriteString("NULL")
				} else {
					insertQuery.WriteString("?")
					queryParams = append(queryParams, val)
				}
			}
			insertQuery.WriteString(")")

			_, err = db.Exec(insertQuery.String(), queryParams...)
			if err != nil {
				return fmt.Errorf("failed to insert row %d: %w", row, err)
			}
		}
	}

	return nil
}

func (q *TrinoQuirks) DropTable(cnxn adbc.ConnectionWithContext, tblName string) error {
	stmt, err := cnxn.NewStatement(context.Background())
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, stmt.Close(context.Background()))
	}()

	if err = stmt.SetSqlQuery(context.Background(), "DROP TABLE IF EXISTS "+tblName); err != nil {
		return err
	}

	_, err = stmt.ExecuteUpdate(context.Background())
	return err
}

func (q *TrinoQuirks) SampleTableSchemaMetadata(tblName string, dt arrow.DataType) arrow.Metadata {
	metadata := map[string]string{}
	switch dt.ID() {
	case arrow.INT32:
		metadata["sql.column_name"] = "ints"
		metadata["sql.database_type_name"] = "INTEGER"
	case arrow.INT64:
		metadata["sql.column_name"] = "ints"
		metadata["sql.database_type_name"] = "BIGINT"
	case arrow.STRING:
		metadata["sql.column_name"] = "strings"
		metadata["sql.database_type_name"] = "VARCHAR"
		metadata["sql.length"] = "255"
		metadata["XDBC:precision"] = "255"
	case arrow.FLOAT32:
		metadata["sql.column_name"] = "floats"
		metadata["sql.database_type_name"] = "REAL"
	case arrow.FLOAT64:
		metadata["sql.column_name"] = "doubles"
		metadata["sql.database_type_name"] = "DOUBLE"
	case arrow.BOOL:
		metadata["sql.column_name"] = "bools"
		metadata["sql.database_type_name"] = "BOOLEAN"
	default:
		return arrow.Metadata{}
	}
	metadata["TRINO:type"] = strings.ToLower(metadata["sql.database_type_name"])

	return arrow.MetadataFrom(metadata)
}

func (q *TrinoQuirks) Alloc() memory.Allocator      { return q.mem }
func (q *TrinoQuirks) BindParameter(idx int) string { return "?" }

// TODO(https://github.com/adbc-drivers/driverbase-go/issues/126)
func (q *TrinoQuirks) SupportsBulkIngest(string) bool              { return false }
func (q *TrinoQuirks) SupportsConcurrentStatements() bool          { return false }
func (q *TrinoQuirks) SupportsCurrentCatalogSchema() bool          { return true }
func (q *TrinoQuirks) SupportsExecuteSchema() bool                 { return false }
func (q *TrinoQuirks) SupportsGetSetOptions() bool                 { return true }
func (q *TrinoQuirks) SupportsPartitionedData() bool               { return false }
func (q *TrinoQuirks) SupportsStatistics() bool                    { return true }
func (q *TrinoQuirks) SupportsTransactions() bool                  { return true }
func (q *TrinoQuirks) SupportsGetParameterSchema() bool            { return false }
func (q *TrinoQuirks) SupportsDynamicParameterBinding() bool       { return false }
func (q *TrinoQuirks) SupportsErrorIngestIncompatibleSchema() bool { return false }
func (q *TrinoQuirks) SupportsGetTableSchema() bool                { return true }
func (q *TrinoQuirks) Catalog() string                             { return "memory" }
func (q *TrinoQuirks) DBSchema() string                            { return "default" }

func (q *TrinoQuirks) GetMetadata(code adbc.InfoCode) any {
	switch code {
	case adbc.InfoDriverName:
		return "ADBC Driver Foundry Driver for Trino"
	case adbc.InfoDriverVersion:
		return "(unknown or development build)"
	case adbc.InfoDriverArrowVersion:
		return "v18.9.0"
	case adbc.InfoVendorVersion:
		return regexp.MustCompile(`Trino [0-9]+`)
	case adbc.InfoVendorArrowVersion:
		return "(unknown or development build)"
	case adbc.InfoDriverADBCVersion:
		return adbc.AdbcVersion1_1_0
	case adbc.InfoVendorName:
		return "Trino"
	case adbc.InfoVendorSql:
		return true
	case adbc.InfoVendorSubstrait:
		return false
	}
	return nil
}

func withQuirks(t *testing.T, fn func(*TrinoQuirks)) {
	dsn := os.Getenv("TRINO_DSN")
	if dsn == "" {
		t.Skip("Set TRINO_DSN environment variable for validation tests")
	}

	q := &TrinoQuirks{dsn: dsn}
	fn(q)
}

type TrinoStatementTests struct {
	validation.StatementTests
}

func TestGetStatisticsIncludesCreatedTable(t *testing.T) {
	withQuirks(t, func(q *TrinoQuirks) {
		ctx := context.Background()

		drv := q.SetupDriver(t)
		defer q.TearDownDriver(t, drv)

		db, err := drv.NewDatabaseWithContext(ctx, q.DatabaseOptions())
		require.NoError(t, err)
		defer func() {
			require.NoError(t, db.Close(ctx))
		}()

		cnxn, err := db.Open(ctx)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, cnxn.Close(ctx))
		}()

		tableName := "adbc_stats_test"
		rec, _, err := array.RecordFromJSON(q.Alloc(), arrow.NewSchema([]arrow.Field{
			{Name: "ints", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			{Name: "strings", Type: arrow.BinaryTypes.String, Nullable: true},
		}, nil), bytes.NewReader([]byte(`[
			{"ints": 1, "strings": "a"},
			{"ints": 2, "strings": null},
			{"ints": 3, "strings": "b"}
		]`)))
		require.NoError(t, err)
		defer rec.Release()

		require.NoError(t, q.CreateSampleTable(tableName, rec))
		defer func() {
			_ = q.DropTable(cnxn, tableName)
		}()

		stats, ok := cnxn.(adbc.ConnectionGetStatistics)
		require.True(t, ok)

		cat := q.Catalog()
		sch := q.DBSchema()
		tblPattern := tableName
		rdr, err := stats.GetStatistics(ctx, &cat, &sch, &tblPattern, true)
		require.NoError(t, err)
		defer rdr.Release()

		require.True(t, adbc.GetStatisticsSchema.Equal(rdr.Schema()))

		var tableStats []testutil.Statistic
		for rdr.Next() {
			rec := rdr.RecordBatch()
			stats := testutil.ExtractStatisticsForTable(rec, cat, sch, tableName)
			if len(stats) > 0 {
				tableStats = append(tableStats, stats...)
			}
		}
		require.NoError(t, rdr.Err())
		require.NotEmpty(t, tableStats, "expected statistics output to include created table %s.%s.%s", cat, sch, tableName)

		// Convert to lookup map for easier access
		statsMap := testutil.StatisticsToLookupMap(tableStats)

		// Validate row count: should be 3 (we inserted 3 rows)
		rowCount, ok := statsMap[int16(adbc.StatisticRowCountKey)].StatisticValue.(float64)
		require.True(t, ok, "expected row count statistic as float64")
		require.InDelta(t, 3.0, rowCount, 0.1, "expected row count to be approximately 3")

		// Column-level statistics are optional (Trino may not compute them for small tables)
		// but if they exist, validate their values
		// Note: Trino GetStatistics returns one statistic per (table, column, key) tuple,
		// so we need to iterate through all stats to find column-level statistics
		for _, stat := range tableStats {
			if stat.ColumnName != nil && *stat.ColumnName == "strings" && stat.StatisticKey == int16(adbc.StatisticNullCountKey) {
				nullCount, ok := stat.StatisticValue.(float64)
				require.True(t, ok, "expected null count to be float64")
				require.InDelta(t, 1.0, nullCount, 0.1, "expected null count for 'strings' to be approximately 1")
			}
		}
	})
}

func TestGetStatisticsWithWildcardCatalog(t *testing.T) {
	withQuirks(t, func(q *TrinoQuirks) {
		ctx := context.Background()

		drv := q.SetupDriver(t)
		defer q.TearDownDriver(t, drv)

		db, err := drv.NewDatabaseWithContext(ctx, q.DatabaseOptions())
		require.NoError(t, err)
		defer func() {
			require.NoError(t, db.Close(ctx))
		}()

		cnxn, err := db.Open(ctx)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, cnxn.Close(ctx))
		}()

		tableName := "adbc_stats_wildcard_test"
		rec, _, err := array.RecordFromJSON(q.Alloc(), arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		}, nil), bytes.NewReader([]byte(`[
			{"id": 1},
			{"id": 2}
		]`)))
		require.NoError(t, err)
		defer rec.Release()

		require.NoError(t, q.CreateSampleTable(tableName, rec))
		defer func() {
			_ = q.DropTable(cnxn, tableName)
		}()

		stats, ok := cnxn.(adbc.ConnectionGetStatistics)
		require.True(t, ok)

		// Test with wildcard catalog pattern (should use system.jdbc.tables)
		cat := q.Catalog()
		wildcardCat := cat[:len(cat)-1] + "%" // Strip last char and add wildcard
		sch := q.DBSchema()
		tblPattern := tableName
		rdr, err := stats.GetStatistics(ctx, &wildcardCat, &sch, &tblPattern, true)
		require.NoError(t, err)
		defer rdr.Release()

		require.True(t, adbc.GetStatisticsSchema.Equal(rdr.Schema()))

		var tableStats []testutil.Statistic
		for rdr.Next() {
			rec := rdr.RecordBatch()
			stats := testutil.ExtractStatisticsForTable(rec, cat, sch, tableName)
			if len(stats) > 0 {
				tableStats = append(tableStats, stats...)
			}
		}
		require.NoError(t, rdr.Err())
		require.NotEmpty(t, tableStats, "expected wildcard catalog query to find table %s.%s.%s", cat, sch, tableName)

		// Convert to lookup map for easier access
		statsMap := testutil.StatisticsToLookupMap(tableStats)

		// Validate at least row count exists
		rowCount, ok := statsMap[int16(adbc.StatisticRowCountKey)].StatisticValue.(float64)
		require.True(t, ok, "expected row count statistic as float64 from wildcard query")
		require.InDelta(t, 2.0, rowCount, 0.1, "expected row count to be approximately 2")
	})
}

func (s *TrinoStatementTests) TestSqlIngestErrors() {
	s.T().Skip()
}

// TestValidation runs the comprehensive ADBC validation test suite
// This is the primary test that validates ADBC specification compliance
func TestValidation(t *testing.T) {
	withQuirks(t, func(q *TrinoQuirks) {
		suite.Run(t, &validation.DatabaseTests{Quirks: q})
		suite.Run(t, &validation.ConnectionTests{Quirks: q})
		suite.Run(t, &validation.StatementTests{Quirks: q})
	})
}

// -------------------- Additional Tests --------------------

type TrinoTests struct {
	suite.Suite

	Quirks *TrinoQuirks

	ctx    context.Context
	driver driverbase.DriverWithContext
	db     adbc.DatabaseWithContext
	cnxn   adbc.ConnectionWithContext
	stmt   adbc.StatementWithContext
}

func (s *TrinoTests) SetupTest() {
	var err error
	s.ctx = context.Background()
	s.driver = s.Quirks.SetupDriver(s.T())
	s.db, err = s.driver.NewDatabaseWithContext(s.ctx, s.Quirks.DatabaseOptions())
	s.NoError(err)
	s.cnxn, err = s.db.Open(s.ctx)
	s.NoError(err)
	s.stmt, err = s.cnxn.NewStatement(s.ctx)
	s.NoError(err)
}

func (s *TrinoTests) TearDownTest() {
	s.NoError(s.stmt.Close(s.ctx))
	s.NoError(s.cnxn.Close(s.ctx))
	s.Quirks.TearDownDriver(s.T(), s.driver)
	s.cnxn = nil
	s.NoError(s.db.Close(s.ctx))
	s.db = nil
	s.driver = nil
}

type selectCase struct {
	name     string
	query    string
	schema   *arrow.Schema
	expected string
}

func (s *TrinoTests) TestIngestQueryId() {
	schema := arrow.NewSchema([]arrow.Field{
		{
			Name:     "ints",
			Type:     arrow.PrimitiveTypes.Int64,
			Nullable: true,
		},
	}, nil)
	batch := testutil.RecordFromJSON(s.T(), s.Quirks.Alloc(), schema, `[{"ints": 1}, {"ints": 2}, {"ints": 3}]`)
	defer batch.Release()
	s.Require().NoError(s.stmt.Bind(s.ctx, batch))
	s.Require().NoError(s.stmt.SetOption(s.ctx, adbc.OptionKeyIngestTargetTable, "foobar"))
	s.Require().NoError(s.stmt.SetOption(s.ctx, adbc.OptionKeyIngestMode, adbc.OptionValueIngestModeReplace))

	_, err := s.stmt.ExecuteUpdate(s.ctx)
	s.Require().NoError(err)
}

func (s *TrinoTests) TestSelect() {
	// Drop table if it exists first, then create test table with basic Trino types
	s.NoError(s.stmt.SetSqlQuery(s.ctx, `DROP TABLE IF EXISTS memory.default.test_types`))
	_, err := s.stmt.ExecuteUpdate(s.ctx)
	s.NoError(err)

	s.NoError(s.stmt.SetSqlQuery(s.ctx, `
		CREATE TABLE memory.default.test_types (
			bool_col BOOLEAN,
			tinyint_col TINYINT,
			int_col INTEGER,
			bigint_col BIGINT,
			float_col REAL,
			double_col DOUBLE,
			varchar_col VARCHAR(100)
		)
	`))
	_, err = s.stmt.ExecuteUpdate(s.ctx)
	s.NoError(err)

	// Insert multiple rows including NULLs to test nullable behavior
	s.NoError(s.stmt.SetSqlQuery(s.ctx, `
		INSERT INTO memory.default.test_types VALUES
			(true, 42, 12345, 9876543210, 3.25, 6.75, 'hello world'),
			(false, NULL, 54321, NULL, 1.5, NULL, NULL),
			(true, 100, 99999, 1234567890, 2.0, 8.5, 'test string')
	`))
	_, err = s.stmt.ExecuteUpdate(s.ctx)
	s.NoError(err)

	for _, testCase := range []selectCase{
		{
			name:  "boolean",
			query: "SELECT bool_col AS istrue FROM memory.default.test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "istrue",
					Type:     arrow.FixedWidthTypes.Boolean,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "istrue",
						"sql.database_type_name": "BOOLEAN",
						"TRINO:type":             "boolean",
					}),
				},
			}, nil),
			expected: `[{"istrue": true}, {"istrue": false}, {"istrue": true}]`,
		},
		{
			name:  "tinyint",
			query: "SELECT tinyint_col AS value FROM memory.default.test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "value",
					Type:     arrow.PrimitiveTypes.Int8,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "value",
						"sql.database_type_name": "TINYINT",
						"TRINO:type":             "tinyint",
					}),
				},
			}, nil),
			expected: `[{"value": 42}, {"value": null}, {"value": 100}]`,
		},
		{
			name:  "int32",
			query: "SELECT int_col AS theanswer FROM memory.default.test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "theanswer",
					Type:     arrow.PrimitiveTypes.Int32,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "theanswer",
						"sql.database_type_name": "INTEGER",
						"TRINO:type":             "integer",
					}),
				},
			}, nil),
			expected: `[{"theanswer": 12345}, {"theanswer": 54321}, {"theanswer": 99999}]`,
		},
		{
			name:  "int64",
			query: "SELECT bigint_col AS theanswer FROM memory.default.test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "theanswer",
					Type:     arrow.PrimitiveTypes.Int64,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "theanswer",
						"sql.database_type_name": "BIGINT",
						"TRINO:type":             "bigint",
					}),
				},
			}, nil),
			expected: `[{"theanswer": 9876543210}, {"theanswer": null}, {"theanswer": 1234567890}]`,
		},
		{
			name:  "float32",
			query: "SELECT float_col AS value FROM memory.default.test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "value",
					Type:     arrow.PrimitiveTypes.Float32,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "value",
						"sql.database_type_name": "REAL",
						"TRINO:type":             "real",
					}),
				},
			}, nil),
			expected: `[{"value": 3.25}, {"value": 1.5}, {"value": 2.0}]`,
		},
		{
			name:  "float64",
			query: "SELECT double_col AS value FROM memory.default.test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "value",
					Type:     arrow.PrimitiveTypes.Float64,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "value",
						"sql.database_type_name": "DOUBLE",
						"TRINO:type":             "double",
					}),
				},
			}, nil),
			expected: `[{"value": 6.75}, {"value": null}, {"value": 8.5}]`,
		},
		{
			name:  "string",
			query: "SELECT varchar_col AS greeting FROM memory.default.test_types",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "greeting",
					Type:     arrow.BinaryTypes.String,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "greeting",
						"sql.database_type_name": "VARCHAR",
						"TRINO:type":             "varchar",
						"sql.length":             "100",
						"XDBC:precision":         "100",
					}),
				},
			}, nil),
			expected: `[{"greeting": "hello world"}, {"greeting": null}, {"greeting": "test string"}]`,
		},
		{
			name:  "timestamp",
			query: "SELECT TIMESTAMP '2024-01-02 03:04:05' AS ts",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "ts",
					Type:     &arrow.TimestampType{Unit: arrow.Second},
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":                  "ts",
						"sql.database_type_name":           "TIMESTAMP",
						"sql.fractional_seconds_precision": "0",
						"TRINO:type":                       "timestamp",
						"XDBC:precision":                   "19",
						"XDBC:scale":                       "0",
					}),
				},
			}, nil),
			expected: `[{"ts": "2024-01-02T03:04:05"}]`,
		},
		{
			name:  "timestamp_with_time_zone",
			query: "SELECT TIMESTAMP '2024-01-02 03:04:05.123456789 +02:00' AS tz",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "tz",
					Type:     &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "UTC"},
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":                  "tz",
						"sql.database_type_name":           "TIMESTAMP WITH TIME ZONE",
						"sql.fractional_seconds_precision": "9",
						"TRINO:type":                       "timestamp with time zone",
						"XDBC:precision":                   "29",
						"XDBC:scale":                       "9",
					}),
				},
			}, nil),
			expected: `[{"tz": "2024-01-02T01:04:05.123456789Z"}]`,
		},
		// The opaque string stores Go's time.Time representation, including the placeholder date.
		{
			name:  "time_with_time_zone",
			query: "SELECT TIME '12:34:56+05:30' AS zoned_time",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "zoned_time",
					Type:     extensions.NewOpaqueType(arrow.BinaryTypes.String, "TIME WITH TIME ZONE", "Trino"),
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":                  "zoned_time",
						"sql.database_type_name":           "TIME WITH TIME ZONE",
						"sql.precision":                    "0",
						"sql.scale":                        "0",
						"sql.fractional_seconds_precision": "0",
						"TRINO:type":                       "time with time zone",
						"XDBC:precision":                   "14",
						"XDBC:scale":                       "0",
					}),
				},
			}, nil),
			expected: `[{"zoned_time": "0000-01-01 12:34:56 +0530 +0530"}]`,
		},
		{
			name:  "time_with_time_zone_us",
			query: "SELECT TIME '12:34:56.123456-04:00' AS zoned_time_us",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "zoned_time_us",
					Type:     extensions.NewOpaqueType(arrow.BinaryTypes.String, "TIME WITH TIME ZONE", "Trino"),
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":                  "zoned_time_us",
						"sql.database_type_name":           "TIME WITH TIME ZONE",
						"sql.precision":                    "6",
						"sql.scale":                        "0",
						"sql.fractional_seconds_precision": "6",
						"TRINO:type":                       "time with time zone",
						"XDBC:precision":                   "21",
						"XDBC:scale":                       "6",
					}),
				},
			}, nil),
			expected: `[{"zoned_time_us": "0000-01-01 12:34:56.123456 -0400 -0400"}]`,
		},
		{
			name:  "decimal",
			query: "SELECT CAST(123.456 AS DECIMAL(7, 3)) AS amount",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "amount",
					Type:     &arrow.Decimal32Type{Precision: 7, Scale: 3},
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":        "amount",
						"sql.database_type_name": "DECIMAL",
						"sql.precision":          "7",
						"sql.scale":              "3",
						"TRINO:type":             "decimal",
						"XDBC:precision":         "7",
						"XDBC:scale":             "3",
					}),
				},
			}, nil),
			expected: `[{"amount": "123.456"}]`,
		},
		{
			name:  "interval_day_to_second",
			query: "SELECT CAST(INTERVAL '123 00:00:01.123456' DAY TO SECOND AS INTERVAL DAY(3) TO SECOND(6)) AS duration",
			schema: arrow.NewSchema([]arrow.Field{
				{
					Name:     "duration",
					Type:     arrow.FixedWidthTypes.MonthDayNanoInterval,
					Nullable: true,
					Metadata: arrow.MetadataFrom(map[string]string{
						"sql.column_name":                  "duration",
						"sql.database_type_name":           "INTERVAL DAY(3) TO SECOND(6)",
						"sql.precision":                    "3",
						"sql.scale":                        "6",
						"sql.fractional_seconds_precision": "6",
						"TRINO:type":                       "interval day(3) to second(6)",
						"XDBC:precision":                   "3",
						"XDBC:scale":                       "6",
					}),
				},
			}, nil),
			expected: `[{"duration": {"months": 0, "days": 123, "nanoseconds": 1123456000}}]`,
		},
	} {
		s.Run(testCase.name, func() {
			s.NoError(s.stmt.SetSqlQuery(s.ctx, testCase.query))

			rdr, rows, err := s.stmt.ExecuteQuery(s.ctx)
			s.NoError(err)
			if rdr != nil {
				defer rdr.Release()
			}

			s.Truef(testCase.schema.Equal(rdr.Schema()), "expected: %s\ngot: %s", testCase.schema, rdr.Schema())
			s.Equal(int64(-1), rows)
			s.Truef(rdr.Next(), "no record, error? %s", rdr.Err())

			expectedRecord, _, err := array.RecordFromJSON(s.Quirks.Alloc(), testCase.schema, bytes.NewReader([]byte(testCase.expected)))
			s.NoError(err)
			defer expectedRecord.Release()

			rec := rdr.RecordBatch()
			s.NotNil(rec)

			s.Truef(array.RecordEqual(expectedRecord, rec), "expected: %s\ngot: %s", expectedRecord, rec)

			s.False(rdr.Next())
			s.NoError(rdr.Err())
		})
	}
}

func (s *TrinoTests) TestTimestampRange() {
	cases := []struct {
		name     string
		query    string
		wantErr  bool
		wantTime time.Time
		wantZone string
	}{
		{
			name:     "maximum nanosecond timestamp",
			query:    "SELECT TIMESTAMP '2262-04-11 23:47:16.854775807'",
			wantTime: time.Date(2262, 4, 11, 23, 47, 16, 854775807, time.UTC),
		},
		{
			name:    "naive timestamp above nanosecond range",
			query:   "SELECT CAST('2262-04-12 00:00:00' AS timestamp(9))",
			wantErr: true,
		},
		{
			name:     "zoned timestamp above nanosecond range",
			wantZone: "UTC",
			query:    "SELECT CAST('9999-12-31 23:59:59.9999999 UTC' AS timestamp(7) with time zone)",
			wantErr:  true,
		},
		{
			name:    "naive timestamp below nanosecond range",
			query:   "SELECT CAST('1677-09-21 00:00:00' AS timestamp(7))",
			wantErr: true,
		},
		{
			name:     "zoned timestamp with nonzero offset",
			wantZone: "UTC",
			query:    "SELECT CAST('2023-05-15 13:45:30.123456789 +05:30' AS timestamp(9) with time zone)",
			wantTime: time.Date(2023, 5, 15, 8, 15, 30, 123456789, time.UTC),
		},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			s.Require().NoError(s.stmt.SetSqlQuery(s.ctx, tc.query))
			rdr, _, err := s.stmt.ExecuteQuery(s.ctx)
			s.Require().NoError(err)
			s.Require().NotNil(rdr)
			defer rdr.Release()

			tsType := rdr.Schema().Field(0).Type.(*arrow.TimestampType)
			s.Equal(arrow.Nanosecond, tsType.Unit)
			s.Equal(tc.wantZone, tsType.TimeZone)
			if tc.wantErr {
				s.False(rdr.Next())
				var adbcErr adbc.Error
				s.Require().ErrorAs(rdr.Err(), &adbcErr)
				s.Equal(adbc.StatusInvalidData, adbcErr.Code)
				if tc.wantZone == "" {
					s.Contains(adbcErr.Msg, "[trino] could not convert timestamp: ")
				}
				s.Contains(adbcErr.Msg, "out of range")
			} else {
				s.Require().True(rdr.Next(), "no record, error? %s", rdr.Err())
				rec := rdr.RecordBatch()
				s.Require().NotNil(rec)
				s.Require().Equal(int64(1), rec.NumRows())
				col := rec.Column(0).(*array.Timestamp)
				s.Equal(tc.wantTime, col.Value(0).ToTime(tsType.Unit))
				s.False(rdr.Next())
				s.NoError(rdr.Err())
			}

			// An out-of-range value must not prevent reusing the statement.
			s.Require().NoError(s.stmt.SetSqlQuery(s.ctx, "SELECT 1"))
			nextRdr, _, err := s.stmt.ExecuteQuery(s.ctx)
			s.Require().NoError(err)
			s.Require().NotNil(nextRdr)
			defer nextRdr.Release()
			s.Require().True(nextRdr.Next())
			s.False(nextRdr.Next())
			s.NoError(nextRdr.Err())
		})
	}
}

type TrinoTestSuite struct {
	suite.Suite

	dsn    string
	mem    *memory.CheckedAllocator
	ctx    context.Context
	driver driverbase.DriverWithContext
	db     adbc.DatabaseWithContext
	cnxn   adbc.ConnectionWithContext
	stmt   adbc.StatementWithContext
}

func (s *TrinoTestSuite) SetupSuite() {
	var err error
	s.dsn = os.Getenv("TRINO_DSN")
	if s.dsn == "" {
		s.T().Skip("Set TRINO_DSN environment variable")
	}

	s.ctx = context.Background()
	s.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)

	s.driver = trino.NewDriver(s.mem)
	s.db, err = s.driver.NewDatabaseWithContext(s.ctx, map[string]string{
		adbc.OptionKeyURI: s.dsn,
	})
	s.NoError(err)

	s.cnxn, err = s.db.Open(s.ctx)
	s.NoError(err)

	s.stmt, err = s.cnxn.NewStatement(s.ctx)
	s.NoError(err)
}

func (s *TrinoTestSuite) TearDownSuite() {
	if s.stmt != nil {
		s.NoError(s.stmt.Close(s.ctx))
	}
	if s.cnxn != nil {
		s.NoError(s.cnxn.Close(s.ctx))
	}
	if s.db != nil {
		s.NoError(s.db.Close(s.ctx))
	}
	s.mem.AssertSize(s.T(), 0)
}

func TestTrinoTypeTests(t *testing.T) {
	dsn := os.Getenv("TRINO_DSN")
	if dsn == "" {
		t.Skip("Set TRINO_DSN environment variable for type tests")
	}

	quirks := &TrinoQuirks{dsn: dsn}
	suite.Run(t, &TrinoTests{Quirks: quirks})
}

func TestTrinoIntegrationSuite(t *testing.T) {
	suite.Run(t, new(TrinoTestSuite))
}

func TestInvalidURIDoesNotExposeSecrets(t *testing.T) {
	const password = "uri-password-sentinel"
	const token = "uri-token-sentinel"
	for _, scheme := range []struct{ name, diagnostic string }{
		{"trino", "invalid Trino URI format"},
		{"http", "invalid DSN format"},
		{"https", "invalid DSN format"},
	} {
		for _, tc := range []struct {
			name       string
			address    string
			diagnostic string
		}{
			{"escape", "localhost/%zz", "failed to parse URL: invalid URL escape"},
			{"port", "localhost:invalid/catalog", "failed to parse URL: invalid port"},
			{"missing userinfo separator and host", "/catalog", "failed to parse URL: invalid port"},
		} {
			t.Run(scheme.name+"/"+tc.name, func(t *testing.T) {
				authoritySeparator := "@"
				if tc.name == "missing userinfo separator and host" {
					authoritySeparator = ""
				}
				uri := scheme.name + "://user:" + password + authoritySeparator + tc.address + "?token=" + token
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				t.Cleanup(func() { mem.AssertSize(t, 0) })
				db, err := trino.NewDriver(mem).NewDatabaseWithContext(context.Background(), map[string]string{adbc.OptionKeyURI: uri})
				if db != nil {
					t.Cleanup(func() { require.NoError(t, db.Close(context.Background())) })
				}
				require.Error(t, err)
				assert.Contains(t, err.Error(), scheme.diagnostic)
				assert.Contains(t, err.Error(), tc.diagnostic)
				assert.NotContains(t, err.Error(), password)
				assert.NotContains(t, err.Error(), token)
				assert.NotContains(t, err.Error(), uri)
			})
		}
	}
}

// TestURIParsing tests the parseTrinoURIToDSN function with various URI formats
func TestURIParsing(t *testing.T) {
	factory := trino.NewTrinoDBFactory()

	tests := []struct {
		name          string
		trinoURI      string
		username      string
		password      string
		expectedDSN   string
		shouldError   bool
		errorContains string
	}{
		{
			name:        "basic trino with port and catalog/schema",
			trinoURI:    "trino://user:pass@localhost:8080/hive/default",
			expectedDSN: "https://user:pass@localhost:8080?catalog=hive&schema=default",
		},
		{
			name:        "trino without port",
			trinoURI:    "trino://user:pass@localhost/memory/default",
			expectedDSN: "https://user:pass@localhost:8443?catalog=memory&schema=default",
		},
		{
			name:        "trino without SSL - should default to 8080",
			trinoURI:    "trino://user:pass@localhost/hive/default?SSL=false",
			expectedDSN: "http://user:pass@localhost:8080?SSL=false&catalog=hive&schema=default",
		},
		{
			name:        "trino without database/catalog",
			trinoURI:    "trino://user:pass@localhost:8080",
			expectedDSN: "https://user:pass@localhost:8080",
		},
		{
			name:        "trino with only catalog, no schema",
			trinoURI:    "trino://user:pass@localhost:8080/postgresql",
			expectedDSN: "https://user:pass@localhost:8080?catalog=postgresql",
		},
		{
			name:        "trino with custom port",
			trinoURI:    "trino://user:pass@example.com:9999/hive/sales",
			expectedDSN: "https://user:pass@example.com:9999?catalog=hive&schema=sales",
		},
		{
			name:        "trino with ip address",
			trinoURI:    "trino://user:pass@127.0.0.1:8080/memory/test",
			expectedDSN: "https://user:pass@127.0.0.1:8080?catalog=memory&schema=test",
		},
		{
			name:        "trino with ipv6 host",
			trinoURI:    "trino://user:pass@[::1]:8080/hive/default",
			expectedDSN: "https://user:pass@[::1]:8080?catalog=hive&schema=default",
		},
		{
			name:        "trino with ipv6 host, default port",
			trinoURI:    "trino://user:pass@[::1]/memory/default",
			expectedDSN: "https://user:pass@[::1]:8443?catalog=memory&schema=default",
		},
		{
			name:        "no credentials in uri",
			trinoURI:    "trino://localhost:8080/hive/default",
			expectedDSN: "https://localhost:8080?catalog=hive&schema=default",
		},
		{
			name:        "only username in uri",
			trinoURI:    "trino://user@localhost:8080/memory/default",
			expectedDSN: "https://user@localhost:8080?catalog=memory&schema=default",
		},
		{
			name:        "override credentials with options",
			trinoURI:    "trino://olduser:oldpass@localhost:8080/hive/default",
			username:    "newuser",
			password:    "newpass",
			expectedDSN: "https://newuser:newpass@localhost:8080?catalog=hive&schema=default",
		},
		{
			name:        "add credentials via options",
			trinoURI:    "trino://localhost:8080/memory/default",
			username:    "admin",
			password:    "secret",
			expectedDSN: "https://admin:secret@localhost:8080?catalog=memory&schema=default",
		},
		{
			name:        "override only username",
			trinoURI:    "trino://user:pass@localhost:8080/hive/default",
			username:    "newuser",
			expectedDSN: "https://newuser:pass@localhost:8080?catalog=hive&schema=default",
		},
		{
			name:        "override only password",
			trinoURI:    "trino://user:pass@localhost:8080/hive/default",
			password:    "newpass",
			expectedDSN: "https://user:newpass@localhost:8080?catalog=hive&schema=default",
		},
		{
			name:        "single query parameter",
			trinoURI:    "trino://user:pass@localhost:8080/hive/default?source=myapp",
			expectedDSN: "https://user:pass@localhost:8080?catalog=hive&schema=default&source=myapp",
		},
		{
			name:        "multiple query parameters",
			trinoURI:    "trino://user:pass@localhost:8080/hive/default?source=myapp&SSL=false&custom_client=test",
			expectedDSN: "http://user:pass@localhost:8080?SSL=false&catalog=hive&custom_client=test&schema=default&source=myapp",
		},
		{
			name:        "ssl parameters with custom port",
			trinoURI:    "trino://user:pass@localhost:8888/memory/default?SSL=false&source=analytics",
			expectedDSN: "http://user:pass@localhost:8888?SSL=false&catalog=memory&schema=default&source=analytics",
		},
		{
			name:        "session properties",
			trinoURI:    "trino://user:pass@localhost:8080/hive/default?session_properties=task_concurrency=8,join_distribution_type=BROADCAST",
			expectedDSN: "https://user:pass@localhost:8080?catalog=hive&schema=default&session_properties=task_concurrency%3D8%2Cjoin_distribution_type%3DBROADCAST",
		},
		{
			name:        "url encoded catalog/schema names",
			trinoURI:    "trino://user:pass@localhost:8080/my%20catalog/my%20schema?source=test",
			expectedDSN: "https://user:pass@localhost:8080?catalog=my+catalog&schema=my+schema&source=test",
		},
		{
			name:        "credentials with special characters",
			trinoURI:    "trino://my%40user:p%40ssword@localhost:8080/hive/default",
			expectedDSN: "https://my%40user:p%40ssword@localhost:8080?catalog=hive&schema=default",
		},
		{
			name:          "invalid trino uri format",
			trinoURI:      "trino://[invalid-uri",
			shouldError:   true,
			errorContains: "invalid Trino URI format",
		},
		{
			name:          "invalid url encoding",
			trinoURI:      "trino://user:pass@%ZZ%invalid:8080/hive/default",
			shouldError:   true,
			errorContains: "invalid Trino URI format",
		},
		{
			name:        "default HTTP port without SSL specified",
			trinoURI:    "trino://user:pass@localhost/hive/default",
			expectedDSN: "https://user:pass@localhost:8443?catalog=hive&schema=default",
		},
		{
			name:        "default HTTPS port with SSL=false",
			trinoURI:    "trino://user:pass@localhost/hive/default?SSL=false",
			expectedDSN: "http://user:pass@localhost:8080?SSL=false&catalog=hive&schema=default",
		},
		{
			name:        "explicit port overrides SSL default",
			trinoURI:    "trino://user:pass@localhost:9999/hive/default?SSL=false",
			expectedDSN: "http://user:pass@localhost:9999?SSL=false&catalog=hive&schema=default",
		},
		{
			name:        "trino with trailing slash",
			trinoURI:    "trino://user:pass@localhost:8080/",
			expectedDSN: "https://user:pass@localhost:8080",
		},
		{
			name:        "trino with catalog and trailing slash",
			trinoURI:    "trino://user:pass@localhost:8080/hive/",
			expectedDSN: "https://user:pass@localhost:8080?catalog=hive",
		},

		// dsn tests
		{
			name:        "session properties (DSN format)",
			trinoURI:    "http://user:pass@localhost:8080?catalog=hive&schema=default&session_properties=task_concurrency%3D8%2Cjoin_distribution_type%3DBROADCAST",
			expectedDSN: "http://user:pass@localhost:8080?catalog=hive&schema=default&session_properties=task_concurrency%3D8%2Cjoin_distribution_type%3DBROADCAST",
		},
		{
			name:        "add credentials via options (DSN format)",
			trinoURI:    "http://localhost:8080?catalog=memory&schema=default&source=myapp&SSL=false&query_max_stage_count=100",
			username:    "admin",
			password:    "secret",
			expectedDSN: "http://admin:secret@localhost:8080?catalog=memory&schema=default&source=myapp&SSL=false&query_max_stage_count=100",
		},
		{
			name:        "override credentials with options (DSN format)",
			trinoURI:    "http://olduser:oldpass@localhost:8080?catalog=hive&schema=default&session_properties=task_concurrency%3D8%2Cjoin_distribution_type%3DBROADCAST",
			username:    "newuser",
			password:    "newpass",
			expectedDSN: "http://newuser:newpass@localhost:8080?catalog=hive&schema=default&session_properties=task_concurrency%3D8%2Cjoin_distribution_type%3DBROADCAST",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := map[string]string{
				adbc.OptionKeyURI: tt.trinoURI,
			}
			if tt.username != "" {
				opts[adbc.OptionKeyUsername] = tt.username
			}
			if tt.password != "" {
				opts[adbc.OptionKeyPassword] = tt.password
			}

			result, err := factory.BuildTrinoDSN(opts)

			if tt.shouldError {
				require.ErrorContains(t, err, tt.errorContains)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.expectedDSN, result)
		})
	}
}

// fakeTrinoServer answers every query with a single row, returned by a
// follow-up request, and records the headers of the request that submitted
// each query (keyed by the query text) and of its follow-up request (keyed by
// "GET " and the query text).
type fakeTrinoServer struct {
	*httptest.Server

	mu      sync.Mutex
	headers map[string]http.Header
	peers   map[string]string
}

func newFakeTrinoServer(t *testing.T) *fakeTrinoServer {
	return startFakeTrinoServer(t, httptest.NewServer)
}

func startFakeTrinoServer(t *testing.T, start func(http.Handler) *httptest.Server) *fakeTrinoServer {
	srv := &fakeTrinoServer{headers: map[string]http.Header{}, peers: map[string]string{}}
	srv.Server = start(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/info" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"starting": false}`)
			return
		}
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/statement":
			query, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			srv.mu.Lock()
			srv.headers[string(query)] = r.Header.Clone()
			srv.peers[string(query)] = r.RemoteAddr
			srv.mu.Unlock()
			nextURI := srv.URL + "/v1/statement/next?query=" + url.QueryEscape(string(query))
			_, _ = fmt.Fprintf(w, `{
				"id": "20260101_000000_00000_abcde",
				"infoUri": "http://localhost/ui/query.html",
				"nextUri": %q,
				"stats": {"state": "QUEUED"}
			}`, nextURI)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/statement/next":
			srv.mu.Lock()
			srv.headers["GET "+r.URL.Query().Get("query")] = r.Header.Clone()
			srv.mu.Unlock()
			_, _ = io.WriteString(w, `{
				"id": "20260101_000000_00000_abcde",
				"infoUri": "http://localhost/ui/query.html",
				"stats": {"state": "FINISHED"},
				"columns": [{"name": "_col0", "type": "integer", "typeSignature": {"rawType": "integer", "arguments": []}}],
				"data": [[1]]
			}`)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func (srv *fakeTrinoServer) header(t *testing.T, query, name string) []string {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	headers, ok := srv.headers[query]
	require.True(t, ok, "query %q was not received", query)
	return headers.Values(name)
}

// queries returns the text of every query submitted to the server.
func (srv *fakeTrinoServer) queries() []string {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	var queries []string
	for query := range srv.headers {
		if !strings.HasPrefix(query, "GET ") {
			queries = append(queries, query)
		}
	}
	return queries
}

func openFakeTrino(t *testing.T, srv *fakeTrinoServer, opts map[string]string) adbc.StatementWithContext {
	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })

	dbOpts := map[string]string{
		adbc.OptionKeyURI: srv.URL + "?clientTags=conn,shared",
	}
	maps.Copy(dbOpts, opts)
	db, err := trino.NewDriver(mem).NewDatabaseWithContext(ctx, dbOpts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close(ctx)) })
	cnxn, err := db.Open(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cnxn.Close(ctx)) })
	stmt, err := cnxn.NewStatement(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, stmt.Close(ctx)) })
	return stmt
}

// queryPeer consumes the result and closes the database before the next
// query, so only a shared transport can reuse the TCP connection.
func (srv *fakeTrinoServer) queryPeer(t *testing.T, db *sql.DB, query string) string {
	t.Helper()
	defer testutil.CheckedClose(t, db)
	var value int
	require.NoError(t, db.QueryRowContext(t.Context(), query).Scan(&value))
	srv.mu.Lock()
	defer srv.mu.Unlock()
	require.NotEmpty(t, srv.peers[query])
	return srv.peers[query]
}

func TestHTTPTransportSharing(t *testing.T) {
	srv := newFakeTrinoServer(t)
	f := trino.NewTrinoDBFactory()
	var wg sync.WaitGroup
	var dbs [4]*sql.DB
	var errs [4]error
	for i := range dbs {
		wg.Go(func() {
			dbs[i], errs[i] = f.CreateDB(t.Context(), "trino", map[string]string{adbc.OptionKeyURI: srv.URL}, nil)
		})
	}
	wg.Wait()
	require.NoError(t, errors.Join(errs[:]...))
	var first string
	for i, db := range dbs {
		peer := srv.queryPeer(t, db, fmt.Sprintf("SELECT %d", i))
		if i == 0 {
			first = peer
		}
		assert.Equal(t, first, peer)
	}

	query := func(sql, params string, opts map[string]string) string {
		t.Helper()
		opts[adbc.OptionKeyURI] = srv.URL + params
		db, err := f.CreateDB(t.Context(), "trino", opts, nil)
		require.NoError(t, err)
		return srv.queryPeer(t, db, sql)
	}
	assert.Equal(t, first, query("SELECT 4", "?custom_client=unknown", map[string]string{}))
	assert.NotEqual(t, first, query("SELECT 5", "?query_timeout=1m", map[string]string{}))
	for _, tc := range []struct{ option, header string }{
		{"trino.http_header.X-Gateway", "X-Gateway"},
		{"trino.impersonation_user", "X-Trino-User"},
	} {
		var previous string
		for _, user := range []string{"alice", "bob"} {
			sql := "SELECT '" + tc.header + user + "'"
			peer := query(sql, "", map[string]string{tc.option: user})
			assert.NotEqual(t, first, peer)
			assert.NotEqual(t, previous, peer)
			assert.Equal(t, []string{user}, srv.header(t, sql, tc.header))
			previous = peer
		}
	}
}

func TestOAuthConnectorHeaderIsolation(t *testing.T) {
	srv := startFakeTrinoServer(t, httptest.NewTLSServer)
	f := trino.NewTrinoDBFactory()
	// Keep the DSN and token cache mode identical so only the HTTP client
	// distinguishes the two OAuth connectors.
	for i, gateway := range []string{"first", "second"} {
		db, err := f.CreateDB(t.Context(), "trino", map[string]string{
			adbc.OptionKeyURI:             srv.URL + "?externalAuthentication=true&SSLVerification=NONE",
			"trino.token_cache":           "memory",
			"trino.http_header.X-Gateway": gateway,
		}, nil)
		require.NoError(t, err)
		query := fmt.Sprintf("SELECT %d", i)
		srv.queryPeer(t, db, query)
		assert.Equal(t, []string{gateway}, srv.header(t, query, "X-Gateway"))
	}
}

func TestHTTPTransportFactoryIsolation(t *testing.T) {
	srv := newFakeTrinoServer(t)
	query := func(sql string) string {
		t.Helper()
		db, err := trino.NewTrinoDBFactory().CreateDB(t.Context(), "trino", map[string]string{adbc.OptionKeyURI: srv.URL}, nil)
		require.NoError(t, err)
		return srv.queryPeer(t, db, sql)
	}
	assert.NotEqual(t, query("SELECT 1"), query("SELECT 2"))
}

func TestHTTPClientConflicts(t *testing.T) {
	for _, params := range []string{"httpProxy=localhost:8080", "socksProxy=localhost:8080", "custom_client=test&SSLVerification=NONE"} {
		_, err := trino.NewTrinoDBFactory().CreateDB(t.Context(), "trino", map[string]string{adbc.OptionKeyURI: "https://localhost?" + params}, nil)
		require.ErrorContains(t, err, "cannot be combined", params)
	}
}

func TestHTTPHeaders(t *testing.T) {
	ctx := context.Background()
	srv := newFakeTrinoServer(t)
	stmt := openFakeTrino(t, srv, map[string]string{
		"trino.http_header.X-Gateway":      "database",
		"trino.http_header.X-Other":        "database",
		"trino.http_header.x-trino-source": "my-source",
		// An empty database header is ignored.
		"trino.http_header.X-Trino-Client-Tags": "",
		"trino.session_user":                    "alice",
	})

	execute := func(query string) {
		require.NoError(t, stmt.SetSqlQuery(ctx, query))
		_, err := stmt.ExecuteUpdate(ctx)
		require.NoError(t, err)
	}

	execute("SELECT 1")
	assert.Equal(t, []string{"conn,shared"}, srv.header(t, "SELECT 1", "X-Trino-Client-Tags"))
	assert.Equal(t, []string{"database"}, srv.header(t, "SELECT 1", "X-Gateway"))
	assert.Equal(t, []string{"my-source"}, srv.header(t, "SELECT 1", "X-Trino-Source"))
	assert.Equal(t, []string{"alice"}, srv.header(t, "SELECT 1", "X-Trino-User"))

	require.NoError(t, stmt.SetOption(ctx, "trino.http_header.X-Gateway", "statement"))
	execute("SELECT 2")
	assert.Equal(t, []string{"conn,shared"}, srv.header(t, "SELECT 2", "X-Trino-Client-Tags"))
	assert.Equal(t, []string{"statement"}, srv.header(t, "SELECT 2", "X-Gateway"))
	assert.Equal(t, []string{"database"}, srv.header(t, "SELECT 2", "X-Other"))

	// Options persist across executions.
	require.NoError(t, stmt.SetSqlQuery(ctx, "SELECT 3"))
	reader, _, err := stmt.ExecuteQuery(ctx)
	require.NoError(t, err)
	for reader.Next() {
	}
	require.NoError(t, reader.Err())
	reader.Release()
	assert.Equal(t, []string{"statement"}, srv.header(t, "SELECT 3", "X-Gateway"))

	// Statement and database headers also apply to the follow-up requests of
	// the query.
	assert.Equal(t, []string{"statement"}, srv.header(t, "GET SELECT 3", "X-Gateway"))
	assert.Equal(t, []string{"database"}, srv.header(t, "GET SELECT 3", "X-Other"))
	assert.Equal(t, []string{"my-source"}, srv.header(t, "GET SELECT 3", "X-Trino-Source"))

	// The header replaces the connection client tags.
	require.NoError(t, stmt.SetOption(ctx, "trino.http_header.X-Trino-Client-Tags", "raw"))
	execute("SELECT 4")
	assert.Equal(t, []string{"raw"}, srv.header(t, "SELECT 4", "X-Trino-Client-Tags"))

	// An empty value clears the option.
	require.NoError(t, stmt.SetOption(ctx, "trino.http_header.X-Trino-Client-Tags", ""))
	require.NoError(t, stmt.SetOption(ctx, "trino.http_header.X-Gateway", ""))
	execute("SELECT 5")
	assert.Equal(t, []string{"conn,shared"}, srv.header(t, "SELECT 5", "X-Trino-Client-Tags"))
	assert.Equal(t, []string{"database"}, srv.header(t, "SELECT 5", "X-Gateway"))
}

func TestHTTPHeadersIngest(t *testing.T) {
	ctx := context.Background()
	srv := newFakeTrinoServer(t)
	stmt := openFakeTrino(t, srv, nil)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "ints", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)
	batch := testutil.RecordFromJSON(t, memory.DefaultAllocator, schema, `[{"ints": 1}, {"ints": 2}]`)
	defer batch.Release()
	require.NoError(t, stmt.SetOption(ctx, "trino.http_header.X-Gateway", "ingest"))
	require.NoError(t, stmt.SetOption(ctx, adbc.OptionKeyIngestTargetTable, "foo"))
	require.NoError(t, stmt.SetOption(ctx, adbc.OptionKeyIngestMode, adbc.OptionValueIngestModeReplace))
	require.NoError(t, stmt.Bind(ctx, batch))
	_, err := stmt.ExecuteUpdate(ctx)
	require.NoError(t, err)

	// Every query run by the ingest (drop, create, insert) carries the header.
	queries := srv.queries()
	require.NotEmpty(t, queries)
	var sawInsert bool
	for _, query := range queries {
		sawInsert = sawInsert || strings.Contains(query, "INSERT")
		assert.Equal(t, []string{"ingest"}, srv.header(t, query, "X-Gateway"), query)
	}
	assert.True(t, sawInsert, "no INSERT among %q", queries)
}

func TestHTTPHeadersExecuteSchema(t *testing.T) {
	ctx := context.Background()
	srv := newFakeTrinoServer(t)
	stmt := openFakeTrino(t, srv, nil)

	require.NoError(t, stmt.SetOption(ctx, "trino.http_header.X-Gateway", "statement"))
	require.NoError(t, stmt.SetSqlQuery(ctx, "SELECT 1"))
	schema, err := stmt.(adbc.StatementExecuteSchema).ExecuteSchema(ctx)
	require.NoError(t, err)
	require.NotNil(t, schema)

	// ExecuteSchema runs a rewritten query, so look it up.
	queries := srv.queries()
	require.Len(t, queries, 1)
	assert.Equal(t, []string{"statement"}, srv.header(t, queries[0], "X-Gateway"))
}

func TestHTTPHeaderOptions(t *testing.T) {
	ctx := context.Background()
	srv := newFakeTrinoServer(t)
	stmt := openFakeTrino(t, srv, nil)
	getter := stmt.(adbc.GetSetOptionsWithContext)

	require.NoError(t, stmt.SetOption(ctx, "trino.http_header.x-gateway", "value"))
	val, err := getter.GetOption(ctx, "trino.http_header.X-Gateway")
	require.NoError(t, err)
	assert.Equal(t, "value", val)

	// Known options that are not set return an empty string.
	val, err = getter.GetOption(ctx, "trino.http_header.X-Unset")
	require.NoError(t, err)
	assert.Equal(t, "", val)

	require.NoError(t, stmt.SetOption(ctx, "trino.http_header.X-Gateway", ""))
	val, err = getter.GetOption(ctx, "trino.http_header.X-Gateway")
	require.NoError(t, err)
	assert.Equal(t, "", val)

	// Unknown options are not found.
	_, err = getter.GetOption(ctx, "trino.statement.unknown")
	var adbcErr adbc.Error
	require.ErrorAs(t, err, &adbcErr)
	assert.Equal(t, adbc.StatusNotFound, adbcErr.Code)

	for _, tc := range []struct {
		key, value string
	}{
		{"trino.http_header.Accept-Encoding", "gzip"},
		{"trino.http_header.Connection", "close"},
		{"trino.http_header.X-Trino-User", "someone"},
		{"trino.http_header.x-trino-catalog", "other"},
		{"trino.http_header.Authorization", "Bearer token"},
		{"trino.http_header.Bad Header", "value"},
		{"trino.http_header.", "value"},
		{"trino.http_header.X-Gateway", "bad\nvalue"},
	} {
		t.Run(tc.key+"="+tc.value, func(t *testing.T) {
			err := stmt.SetOption(ctx, tc.key, tc.value)
			var adbcErr adbc.Error
			require.ErrorAs(t, err, &adbcErr)
			assert.Equal(t, adbc.StatusInvalidArgument, adbcErr.Code)
		})
	}

	for _, opts := range []map[string]string{
		{"trino.http_header.X-Trino-Session": "value"},
		{"trino.http_header.Bad Header": "value"},
		{"trino.http_header.X-Foo": "a", "trino.http_header.x-foo": "b"},
	} {
		t.Run(fmt.Sprint(opts), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			dbOpts := map[string]string{adbc.OptionKeyURI: srv.URL}
			maps.Copy(dbOpts, opts)
			_, err := trino.NewDriver(mem).NewDatabaseWithContext(ctx, dbOpts)
			var adbcErr adbc.Error
			require.ErrorAs(t, err, &adbcErr)
			assert.Equal(t, adbc.StatusInvalidArgument, adbcErr.Code)
		})
	}
}
