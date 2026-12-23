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
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/adbc-drivers/driverbase-go/sqlwrapper"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/trinodb/trino-go-client/trino"
)

func isNestedTypeName(signature string) bool {
	base, _, _ := strings.Cut(signature, "(")
	switch strings.ToUpper(base) {
	case "ARRAY", "MAP", "ROW":
		return true
	}
	return false
}

// parseTypeArguments returns the base type name and top-level type arguments.
func parseTypeArguments(signature string) (base string, args []string, err error) {
	base, rawArgs, ok := strings.Cut(signature, "(")
	if !ok || !strings.HasSuffix(rawArgs, ")") {
		return "", nil, fmt.Errorf("invalid Trino type %q", signature)
	}
	rawArgs = strings.TrimSuffix(rawArgs, ")")
	depth, start, quoted := 0, 0, false
	for i, c := range rawArgs {
		switch {
		case c == '"':
			quoted = !quoted
		case quoted:
		case c == '(':
			depth++
		case c == ')':
			depth--
			if depth < 0 {
				return "", nil, fmt.Errorf("unmatched ')' in %q", signature)
			}
		case c == ',' && depth == 0:
			args = append(args, strings.TrimSpace(rawArgs[start:i]))
			start = i + 1
		}
	}
	if quoted || depth != 0 {
		return "", nil, fmt.Errorf("unterminated type or field name in %q", signature)
	}
	args = append(args, strings.TrimSpace(rawArgs[start:]))
	if slices.Contains(args, "") {
		return "", nil, fmt.Errorf("empty type argument in %q", signature)
	}
	return strings.ToUpper(base), args, nil
}

var quotedField = regexp.MustCompile(`^"((?:[^"]|"")*)"\s+(.+)$`)

// rowField returns the field name and type, assigning field<i> to anonymous fields.
func rowField(arg string, index int) (name, fieldType string) {
	if match := quotedField.FindStringSubmatch(arg); match != nil {
		return strings.ReplaceAll(match[1], `""`, `"`), match[2]
	}
	// Anonymous fields can themselves have spaces, e.g. DECIMAL(10, 2)
	// or TIMESTAMP(3) WITH TIME ZONE.
	first, rest, ok := strings.Cut(arg, " ")
	if !ok || strings.Contains(first, "(") || strings.HasPrefix(arg, "INTERVAL ") ||
		rest == "WITH TIME ZONE" || arg == "DOUBLE PRECISION" {
		return "field" + strconv.Itoa(index), arg
	}
	return first, strings.TrimSpace(rest)
}

func (m *trinoTypeConverter) containerField(name, signature string) (arrow.Field, error) {
	field := arrow.Field{Name: name, Nullable: true, Metadata: arrow.MetadataFrom(map[string]string{
		sqlwrapper.MetaKeyColumnName:       name,
		sqlwrapper.MetaKeyDatabaseTypeName: signature,
	})}
	base, args, err := parseTypeArguments(signature)
	if err != nil {
		return arrow.Field{}, err
	}
	switch base {
	case "ARRAY":
		if len(args) != 1 {
			return arrow.Field{}, fmt.Errorf("expected one array element type in %q", signature)
		}
		elem, err := m.nestedField("item", args[0])
		if err != nil {
			return arrow.Field{}, err
		}
		// Keep the existing integer array representation inside containers too.
		if arrow.IsSignedInteger(elem.Type.ID()) {
			elem.Type = arrow.PrimitiveTypes.Int64
		}
		field.Type = arrow.ListOfField(elem)
	case "ROW":
		fields := make([]arrow.Field, len(args))
		for i, arg := range args {
			fields[i], err = m.nestedField(rowField(arg, i))
			if err != nil {
				return arrow.Field{}, err
			}
		}
		field.Type = arrow.StructOf(fields...)
	case "MAP":
		if len(args) != 2 {
			return arrow.Field{}, fmt.Errorf("expected key and value types in %q", signature)
		}
		key, err := m.nestedField("key", args[0])
		if err != nil {
			return arrow.Field{}, err
		}
		// Trino sends JSON object names, including for composite keys.
		// Their Java string representation cannot be parsed unambiguously.
		if !canDecodeMapKey(key) {
			field.Type, err = extensions.NewJSONType(arrow.BinaryTypes.String)
			return field, err
		}
		key.Nullable = false
		value, err := m.nestedField("value", args[1])
		if err != nil {
			return arrow.Field{}, err
		}
		field.Type = arrow.MapOfFields(key, value)
	}
	return field, nil
}

func canDecodeMapKey(key arrow.Field) bool {
	switch key.Type.(type) {
	case *arrow.MapType, *arrow.ListType, *arrow.StructType, *arrow.NullType, *extensions.OpaqueType, *extensions.JSONType:
		return false
	}
	// A lossy conversion could turn distinct keys into duplicates.
	if text, ok := key.Metadata.GetValue(sqlwrapper.MetaKeyFractionalSecondsPrecision); ok {
		precision, err := strconv.Atoi(text)
		return err == nil && precision <= 9
	}
	return true
}

var intervalScale = regexp.MustCompile(`SECOND\((?:[0-9]+,\s*)?([0-9]+)\)$`)
var scalarParameters = regexp.MustCompile(`^(CHAR|VARCHAR|DECIMAL|TIME|TIMESTAMP)\(([0-9]+)(?:,\s*([0-9]+))?\)( WITH TIME ZONE)?$`)

func (m *trinoTypeConverter) nestedField(name, signature string) (arrow.Field, error) {
	if isNestedTypeName(signature) {
		return m.containerField(name, signature)
	}
	col := sqlwrapper.ColumnType{Name: name, DatabaseTypeName: signature}
	if strings.HasPrefix(signature, "INTERVAL ") {
		if args := intervalScale.FindStringSubmatch(signature); args != nil {
			scale, err := strconv.ParseInt(args[1], 10, 32)
			if err != nil {
				return arrow.Field{}, err
			}
			col.Scale = &scale
		}
	}
	if args := scalarParameters.FindStringSubmatch(signature); args != nil {
		col.DatabaseTypeName = args[1] + args[4]
		n, err := strconv.ParseInt(args[2], 10, 32)
		if err != nil {
			return arrow.Field{}, err
		}
		switch args[1] {
		case "CHAR", "VARCHAR":
			col.Length = &n
		case "DECIMAL":
			scale, err := strconv.ParseInt(args[3], 10, 32)
			if err != nil {
				return arrow.Field{}, err
			}
			col.Precision, col.Scale = &n, &scale
		default:
			col.Precision = &n
		}
	}
	dt, nullable, metadata, err := m.ConvertRawColumnType(col)
	if err != nil {
		return arrow.Field{}, err
	}
	// The default converter rounds TIME precision down. Round up here so
	// distinct map keys keep their fractional seconds.
	if col.DatabaseTypeName == "TIME" && col.Precision != nil {
		unit := convertPrecisionToTimeUnit(*col.Precision)
		if unit <= arrow.Millisecond {
			dt = &arrow.Time32Type{Unit: unit}
		} else {
			dt = &arrow.Time64Type{Unit: unit}
		}
	}
	return arrow.Field{Name: name, Type: dt, Nullable: nullable, Metadata: metadata}, nil
}

type rowInserter struct {
	builder *array.StructBuilder
	fields  []sqlwrapper.Inserter
}

func (m *trinoTypeConverter) newRowInserter(dt *arrow.StructType, b *array.StructBuilder) (sqlwrapper.Inserter, error) {
	fields := make([]sqlwrapper.Inserter, dt.NumFields())
	for i, f := range dt.Fields() {
		child, err := m.CreateInserter(&f, b.FieldBuilder(i))
		if err != nil {
			return nil, fmt.Errorf("create inserter for field %q: %w", f.Name, err)
		}
		fields[i] = child
	}
	return &rowInserter{builder: b, fields: fields}, nil
}

func (ins *rowInserter) AppendValue(value any) error {
	row, ok := value.(trino.Row)
	if value != nil && !ok {
		return fmt.Errorf("expected trino.Row, got %T", value)
	}
	if !row.Valid {
		ins.builder.AppendNull()
		return nil
	}
	if row.Len() != len(ins.fields) {
		return fmt.Errorf("expected %d row fields, got %d", len(ins.fields), row.Len())
	}
	ins.builder.Append(true)
	for i, field := range ins.fields {
		if err := field.AppendValue(row.Value(i)); err != nil {
			return fmt.Errorf("append field %q: %w", row.Name(i), err)
		}
	}
	return nil
}

type mapInserter struct {
	builder   *array.MapBuilder
	appendKey func(string) error
	item      sqlwrapper.Inserter
}

func (m *trinoTypeConverter) newMapInserter(dt *arrow.MapType, b *array.MapBuilder) (sqlwrapper.Inserter, error) {
	field := dt.ItemField()
	item, err := m.CreateInserter(&field, b.ItemBuilder())
	if err != nil {
		return nil, err
	}
	// Numeric, binary, date, time and UUID builders accept the wire text.
	// Use the scalar inserters for strings (including Arrow's null sentinel)
	// and Trino's interval syntax.
	appendKey := b.KeyBuilder().AppendValueFromString
	key := dt.KeyField()
	switch t := key.Type.(type) {
	case *arrow.StringType, *arrow.MonthDayNanoIntervalType:
		keyIns, err := m.CreateInserter(&key, b.KeyBuilder())
		if err != nil {
			return nil, err
		}
		appendKey = func(s string) error { return keyIns.AppendValue(s) }
	case *arrow.TimestampType:
		if t.TimeZone != "" {
			appendKey = func(s string) error {
				stamp, err := parseZonedKey(s)
				if err != nil {
					return err
				}
				b.KeyBuilder().(*array.TimestampBuilder).AppendTime(stamp)
				return nil
			}
		}
	}
	return &mapInserter{builder: b, appendKey: appendKey, item: item}, nil
}

// Trino writes a zone ID or a numeric offset after the wall-clock time.
func parseZonedKey(s string) (time.Time, error) {
	i := strings.LastIndexByte(s, ' ')
	if i < 0 || i == len(s)-1 {
		return time.Time{}, fmt.Errorf("missing timestamp zone in %q", s)
	}
	zone := s[i+1:]
	if zone[0] == '+' || zone[0] == '-' {
		return time.Parse(time.DateTime+" -07:00", s)
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return time.Time{}, err
	}
	return time.ParseInLocation(time.DateTime, s[:i], loc)
}

func (ins *mapInserter) AppendValue(value any) error {
	if value == nil {
		ins.builder.AppendNull()
		return nil
	}
	entries, ok := value.(map[string]any)
	if !ok {
		return fmt.Errorf("expected map[string]any, got %T", value)
	}
	ins.builder.Append(true)
	// Go map iteration order is unspecified. Emit reproducible batches.
	for _, k := range slices.Sorted(maps.Keys(entries)) {
		if k == array.NullValueStr && ins.builder.KeyBuilder().Type().ID() != arrow.STRING {
			return fmt.Errorf("invalid map key %q for %s", k, ins.builder.KeyBuilder().Type())
		}
		if err := ins.appendKey(k); err != nil {
			return fmt.Errorf("parse map key %q: %w", k, err)
		}
		if err := ins.item.AppendValue(entries[k]); err != nil {
			return fmt.Errorf("append value for key %q: %w", k, err)
		}
	}
	return nil
}

type containerJSONInserter struct {
	builder array.Builder
}

// trino.Row stores its fields privately. Encode rows positionally even when
// they occur inside another row, list or map.
var rowMarshaler = json.MarshalToFunc(func(enc *jsontext.Encoder, row trino.Row) error {
	if !row.Valid {
		return enc.WriteToken(jsontext.Null)
	}
	values := make([]any, row.Len())
	for i := range values {
		values[i] = row.Value(i)
	}
	return json.MarshalEncode(enc, values)
})

func (ins *containerJSONInserter) AppendValue(value any) error {
	if value == nil {
		ins.builder.AppendNull()
		return nil
	}
	data, err := json.Marshal(value, json.WithMarshalers(rowMarshaler), json.Deterministic(true))
	if err != nil {
		return fmt.Errorf("encode Trino container: %w", err)
	}
	return ins.builder.AppendValueFromString(string(data))
}
