import uuid
from datetime import datetime, timezone

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc


def add_date_fields(table: pa.Table):
    """
    Adds year, month, and day fields to the given PyArrow table based on the timestamp field.
    Args:
        table (pa.Table): The input PyArrow table containing a timestamp field named 'ts'.
    Returns:
        pa.Table: A new PyArrow table with additional fields for year, month, and day.
    """
    return (
        table.append_column(
            pa.field("year", pa.uint16()),
            pc.cast(pc.year(table["ts"]), pa.uint16()),
        )
        .append_column(
            pa.field("month", pa.uint8()),
            pc.cast(pc.month(table["ts"]), pa.uint8()),
        )
        .append_column(
            pa.field("day", pa.uint8()), pc.cast(pc.day(table["ts"]), pa.uint8())
        )
    )

def get_schemas():
    """
    Returns the base and final schemas for the dataset.
    The base schema includes the initial fields, while the final schema includes additional date fields (year, month, day) derived from the timestamp field.
    Returns:
        dict: A dictionary containing the base and final schemas.
    """
    schema = pa.schema(
            [
                ("is_gift", pa.bool_()),
                ("category", pa.string()),
                ("qty", pa.uint32()),
                ("unit_price", pa.float32()),
                ("ts", pa.timestamp("ms")),
                ("name", pa.string()),
                ("id", pa.uuid()),
            ]
        )

    date_fields = [
        pa.field("year", pa.uint16()),
        pa.field("month", pa.uint8()),
        pa.field("day", pa.uint8()),
    ]

    final_schema = pa.schema(list(schema) + date_fields)


    return {
        "base": schema,
        "final": final_schema
    }

def generate_data(num_rows: int, num_categories: int):
    """
    Generates random data for the dataset.
    Args:
        num_rows (int): The number of rows to generate.
        num_categories (int): The number of unique categories to generate.
    Returns:
        dict: A dictionary containing the generated data for each field.
    """
    if num_categories <= 0 or num_rows % num_categories != 0:
        raise ValueError(
            f"num_rows must be divisible by num_categories. Got: {num_rows} and {num_categories}"
        )

    categories = np.concatenate(
            [np.repeat(f"Category_{i}", num_rows // num_categories) for i in range(1, num_categories + 1)]
        )
    ts = get_spaced_timestamps_per_category(num_rows, num_categories)

    return {
                "id": pa.array(
                    [uuid.uuid4().bytes for _ in range(num_rows)], type=pa.uuid()
                ),
                "name": pa.array([f"Name_{i}" for i in range(num_rows)]),
                "qty": pa.array(np.random.randint(1, 100, size=num_rows), type=pa.uint8()),
                "unit_price": pa.array(
                    np.round(np.random.rand(num_rows) * 100, decimals=4), type=pa.float32()
                ),
                "is_gift": pa.array(
                    np.random.choice([True, False], size=num_rows), type=pa.bool_()
                ),
                "category": pa.array(categories),
                # tolist() copies the data, else pyarrow shares memory with the numpy array and the script can hang on exit
                "ts": pa.array(ts.tolist(), type=pa.timestamp("ms")),
            }

def get_spaced_timestamps_per_category(num_rows: int, num_categories: int):
    """
    Generates spaced timestamps for each category.
    Args:
        num_rows (int): The number of rows to generate.
        num_categories (int): The number of unique categories to generate.
    Returns:
        np.ndarray: An array of spaced timestamps for each category.
    """
    step = 1000 * 60 * 5  # 5 minutes in milliseconds
    start_time = int(datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
    ts = np.concatenate(
        [
            np.arange(start_time, start_time + (num_rows // num_categories) * step, step)
            for _ in range(num_categories)
        ]
    )
    return ts
