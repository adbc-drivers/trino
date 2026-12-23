// Copyright (c) 2026 ADBC Drivers Contributors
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

package trino

import (
	"testing"

	"github.com/adbc-drivers/driverbase-go/sqlwrapper"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

func TestContainerSchema(t *testing.T) {
	signature := `ROW("mixed ""case"", (x)" MAP(INTEGER, ARRAY(ROW(a VARCHAR(10), b DECIMAL(12, 3)))), TIMESTAMP(6) WITH TIME ZONE, INTERVAL DAY TO SECOND)`
	dt, nullable, md, err := typeConverter.ConvertRawColumnType(sqlwrapper.ColumnType{Name: "r", DatabaseTypeName: signature})
	require.NoError(t, err)
	require.True(t, nullable)
	require.Equal(t, signature, md.ToMap()[sqlwrapper.MetaKeyDatabaseTypeName])

	row := dt.(*arrow.StructType)
	require.Equal(t, `mixed "case", (x)`, row.Field(0).Name)
	m := row.Field(0).Type.(*arrow.MapType)
	require.False(t, m.KeyField().Nullable)
	require.Equal(t, arrow.PrimitiveTypes.Int32, m.KeyType())
	require.True(t, m.ItemField().Nullable)
	fields := m.ItemType().(*arrow.ListType).Elem().(*arrow.StructType)
	require.Equal(t, arrow.BinaryTypes.String, fields.Field(0).Type)
	require.Equal(t, &arrow.Decimal64Type{Precision: 12, Scale: 3}, fields.Field(1).Type)
	require.Equal(t, "field1", row.Field(1).Name)
	require.Equal(t, &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, row.Field(1).Type)
	require.Equal(t, "field2", row.Field(2).Name)
	require.Equal(t, arrow.FixedWidthTypes.MonthDayNanoInterval, row.Field(2).Type)
}

func TestInvalidContainerSignature(t *testing.T) {
	for _, signature := range []string{"MAP(INTEGER)", "MAP(, VARCHAR)", "ARRAY(INTEGER, BOOLEAN)", `ROW("bad INTEGER)`, "ROW(ARRAY(INTEGER)"} {
		_, err := typeConverter.containerField("c", signature)
		require.Error(t, err, signature)
	}
}

func TestMapKeys(t *testing.T) {
	for _, tc := range []struct {
		signature, key string
		dt             arrow.DataType
		expected       string
	}{
		{"VARCHAR(6)", array.NullValueStr, arrow.BinaryTypes.String, array.NullValueStr},
		{"TINYINT", "-128", arrow.PrimitiveTypes.Int8, "-128"},
		{"BIGINT", "9223372036854775807", arrow.PrimitiveTypes.Int64, "9223372036854775807"},
		{"BOOLEAN", "true", arrow.FixedWidthTypes.Boolean, "true"},
		{"DOUBLE", "1.25", arrow.PrimitiveTypes.Float64, "1.25"},
		{"DECIMAL(20, 4)", "1234567890123456.1234", &arrow.Decimal128Type{Precision: 20, Scale: 4}, "1234567890123456.1234"},
		{"DATE", "2024-02-29", arrow.FixedWidthTypes.Date32, "2024-02-29"},
		{"TIME(2)", "13:45:10.23", arrow.FixedWidthTypes.Time32ms, "13:45:10.230"},
		{"TIMESTAMP(3)", "2024-02-29 01:02:03.456", &arrow.TimestampType{Unit: arrow.Millisecond}, "2024-02-29T01:02:03.456"},
		{"TIMESTAMP(3) WITH TIME ZONE", "2024-02-29 01:02:03.456 +01:00", &arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "UTC"}, "2024-02-29T00:02:03.456Z"},
		{"UUID", "12151fd2-7586-11e9-8f9e-2a86e4085a59", extensions.NewUUIDType(), "12151fd2-7586-11e9-8f9e-2a86e4085a59"},
	} {
		t.Run(tc.signature, func(t *testing.T) {
			field, err := typeConverter.containerField("m", "MAP("+tc.signature+", ARRAY(INTEGER))")
			require.NoError(t, err)
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			b := array.NewBuilder(mem, field.Type)
			defer b.Release()
			ins, err := typeConverter.CreateInserter(&field, b)
			require.NoError(t, err)
			require.NoError(t, ins.AppendValue(map[string]any{tc.key: []any{int64(1), nil}}))
			result := b.NewArray().(*array.Map)
			defer result.Release()
			require.True(t, arrow.TypeEqual(tc.dt, result.Keys().DataType()))
			require.Zero(t, result.Keys().NullN())
			require.Equal(t, tc.expected, result.Keys().ValueStr(0))
			values := result.Items().(*array.List).ListValues().(*array.Int64)
			require.Equal(t, int64(1), values.Value(0))
			require.True(t, values.IsNull(1))
		})
	}
}

func TestInvalidMapKey(t *testing.T) {
	field, err := typeConverter.containerField("m", "MAP(TINYINT, VARCHAR)")
	require.NoError(t, err)
	b := array.NewBuilder(memory.DefaultAllocator, field.Type)
	defer b.Release()
	ins, err := typeConverter.CreateInserter(&field, b)
	require.NoError(t, err)
	require.ErrorContains(t, ins.AppendValue(map[string]any{"128": "bad"}), "map key")
}

func TestMapKeyFallback(t *testing.T) {
	for _, key := range []string{"ARRAY(VARCHAR)", "ROW(a INTEGER)", "TIMESTAMP(12)", "INTERVAL DAY(2) TO SECOND(12)", "UNKNOWN"} {
		t.Run(key, func(t *testing.T) {
			field, err := typeConverter.containerField("m", "MAP("+key+", VARCHAR)")
			require.NoError(t, err)
			require.IsType(t, &extensions.JSONType{}, field.Type)
			b := array.NewBuilder(memory.DefaultAllocator, field.Type)
			defer b.Release()
			ins, err := typeConverter.CreateInserter(&field, b)
			require.NoError(t, err)
			require.NoError(t, ins.AppendValue(nil))
			require.NoError(t, ins.AppendValue(map[string]any{}))
			require.NoError(t, ins.AppendValue(map[string]any{"text": nil}))
			result := b.NewArray().(array.ExtensionArray)
			defer result.Release()
			values := result.Storage().(*array.String)
			require.True(t, values.IsNull(0))
			require.Equal(t, "{}", values.Value(1))
			require.JSONEq(t, `{"text":null}`, values.Value(2))
		})
	}
}

func TestNestedIntervals(t *testing.T) {
	field, err := typeConverter.containerField("m", "MAP(INTERVAL YEAR(1) TO MONTH, ARRAY(INTERVAL DAY(1) TO SECOND(6)))")
	require.NoError(t, err)
	b := array.NewBuilder(memory.DefaultAllocator, field.Type)
	defer b.Release()
	ins, err := typeConverter.CreateInserter(&field, b)
	require.NoError(t, err)
	require.NoError(t, ins.AppendValue(map[string]any{"-2-6": []any{"-0 00:00:00.123456"}}))
	result := b.NewArray().(*array.Map)
	defer result.Release()
	require.Equal(t, arrow.MonthDayNanoInterval{Months: -30}, result.Keys().(*array.MonthDayNanoInterval).Value(0))
	intervals := result.Items().(*array.List).ListValues().(*array.MonthDayNanoInterval)
	require.Equal(t, arrow.MonthDayNanoInterval{Nanoseconds: -123456000}, intervals.Value(0))
}
