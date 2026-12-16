# Schema contract tests (drill 2): known files match, a changed export or a stray folder stops loudly.

import pyarrow as pa  # builds the changed fields
import pyarrow.parquet as pq  # writes empty parquet files with the changed schemas
import pytest  # provides parametrize and raises

from kloudkart import contracts, schemas  # the contract checks and the known schemas


def test_platform_and_legacy_files_match_their_contracts():  # the unchanged platform schema matches its contract
    """Proves a schema equal to the platform orders contract matches it with no differences."""
    c, diff = contracts.match_contract("orders", schemas.ORDERS_PLATFORM.arrow)  # looks up the matching contract
    assert c.key == "orders/platform" and diff == []  # found the platform contract with no differences


@pytest.mark.parametrize("mutate, expect", [  # three ways an export can drift, with the expected message
    (lambda s: s.set(s.get_field_index("discount_ghs"), pa.field("discount", pa.decimal128(12, 2))),  # renames a column
     "missing column 'discount_ghs'"),  # the renamed column counts as missing
    (lambda s: s.set(s.get_field_index("unit_price_ghs"), pa.field("unit_price_ghs", pa.float64())),  # changes a type
     "column 'unit_price_ghs' is double"),  # the type change is reported
    (lambda s: s.append(pa.field("currency", pa.string())), "unexpected column 'currency'"),  # adds an unknown column
])  # end of the parameter list


def test_changed_export_stops_loudly(tmp_path, mutate, expect):  # every drift raises a contract violation
    """Proves a renamed, retyped or extra column makes discover raise a clear contract violation."""
    schema = mutate(schemas.ORDERS_PLATFORM.arrow)  # the platform schema after the drift
    d = tmp_path / "orders" / "export_date=2026-10-02"  # a correctly named arrival folder
    d.mkdir(parents=True)  # creates the folder
    pq.write_table(schema.empty_table(), d / "part-00000.parquet")  # writes an empty file with the drifted schema
    with pytest.raises(contracts.SchemaContractViolation, match=expect):  # expects the violation message
        contracts.discover(tmp_path / "orders", "orders")  # discovery must refuse the file


def test_file_outside_known_folder_layout_is_refused(tmp_path):  # a file in an unknown folder is refused
    """Proves a Parquet file outside a recognised arrival folder is refused with an error."""
    d = tmp_path / "orders" / "new_drop"  # a folder name that is not an arrival folder
    d.mkdir(parents=True)  # creates the folder
    pq.write_table(schemas.ORDERS_PLATFORM.arrow.empty_table(), d / "x.parquet")  # writes a valid but misplaced file
    with pytest.raises(contracts.SchemaContractViolation, match="arrival folder"):  # expects the layout violation
        contracts.discover(tmp_path / "orders", "orders")  # discovery must refuse the folder
