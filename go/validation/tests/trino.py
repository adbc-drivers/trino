# Copyright (c) 2025 ADBC Drivers Contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import functools
import re
from pathlib import Path

from adbc_drivers_validation import model, quirks


class TrinoQuirks(model.DriverQuirks):
    name = "trino"
    driver = "adbc_driver_trino"
    driver_name = "ADBC Driver Foundry Driver for Trino"
    vendor_name = "Trino"
    vendor_version = re.compile(r"Trino 484")
    short_version = "484"
    features = model.DriverFeatures(
        connection_get_table_schema=True,
        connection_set_current_catalog=True,
        connection_set_current_schema=True,
        connection_transactions=True,
        get_objects=True,
        get_objects_constraints_foreign=False,
        get_objects_constraints_primary=False,
        get_objects_constraints_unique=False,
        metadata_type_name=True,
        statement_bind=True,
        statement_bulk_ingest=True,
        statement_bulk_ingest_catalog=True,
        statement_bulk_ingest_schema=True,
        statement_bulk_ingest_temporary=False,
        statement_execute_schema=True,
        statement_get_parameter_schema=False,
        statement_prepare=True,
        statement_rows_affected=True,
        current_catalog="memory",
        current_schema="default",
        secondary_schema="secondschema",
        secondary_catalog="secondmemory",
        secondary_catalog_schema="myschema",
        supported_info_fields={
            "sql_schema_term": "schema",
            "sql_catalog_term": "catalog",
        },
        supported_xdbc_fields=[],
    )
    setup = model.DriverSetup(
        database={
            "uri": model.FromEnv("TRINO_DSN"),
        },
        connection={},
        statement={},
    )

    @property
    def queries_paths(self) -> tuple[Path]:
        return (Path(__file__).parent.parent / "queries",)

    @functools.cached_property
    def query_set(self) -> model.QuerySet:
        # Trino reports canonical type names, without timestamp precision.
        # Keep the SQL labels (including precision) for the generated docs.
        queries = super().query_set.queries.copy()
        for name, query in queries.items():
            tags = query.metadata().tags
            label = tags.field_type_name or tags.sql_type_name
            if not isinstance(label, str):
                continue
            field_type = re.sub(r"^timestamp\(\d+\)", "timestamp", label.lower())
            field_type = {"int": "integer", "double precision": "double"}.get(
                field_type, field_type
            )
            override = {"tags": {"field-type-name": field_type}}
            queries[name] = model.Query(
                name=name,
                query=query.query,
                metadata_paths=[override, *(query.metadata_paths or [])],
            )
        return model.QuerySet(queries)

    def bind_parameter(self, index: int) -> str:
        return "?"

    def is_table_not_found(self, table_name: str, error: Exception) -> bool:
        # Check if the error indicates a table not found condition
        error_str = str(error).lower()
        return (
            "table" in error_str
            and (
                "does not exist" in error_str
                or "doesn't exist" in error_str
                or "not found" in error_str
            )
            and table_name.lower() in error_str
        )

    def quote_one_identifier(self, identifier: str) -> str:
        identifier = identifier.replace('"', '""')
        return f'"{identifier}"'

    def split_statement(self, statement: str) -> list[str]:
        return quirks.split_statement(statement, dialect=self.name)


QUIRKS = [TrinoQuirks()]
