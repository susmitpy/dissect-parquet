import shutil
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from lib import add_date_fields, generate_data, get_schemas

OUTPUT_DIR = Path(__file__).parent / "data" / "output"


def main():
    s = get_schemas()

    num_rows = 1000 * 50
    num_categories = 5

    table = pa.table(
        generate_data(num_rows, num_categories),
        schema=s["base"],
    )

    table = add_date_fields(table)

    is_valid = table.schema.equals(s["final"], check_metadata=False)
    if not is_valid:
        raise ValueError(
            f"Schema mismatch.\nExpected:\n{s['final']}\nGot:\n{table.schema}"
        )

    # View the first 2 rows of the table
    print(table.slice(0, 2))

    shutil.rmtree(
        OUTPUT_DIR, ignore_errors=True
    )  # Clean up the output directory if it exists

    # Write to the `data/output` directory
    pq.write_to_dataset(
        table,
        version="2.6",
        use_dictionary=["category"],
        column_encoding={"ts": "DELTA_BINARY_PACKED"},
        root_path=OUTPUT_DIR,
        basename_template="order-{i}.parquet",
        partition_cols=["year", "month", "day"],
        row_group_size=288,  # Rows per category in a day (1 row every 5 minutes)
    )


if __name__ == "__main__":
    main()
