# Dissect Parquet: A Look at Parquet Internals

## Objective

We will dissect Parquet files to understand how and why they are very efficient in terms of storage and performance. We will look into the factors which allow processing engines like Spark to perform predicate pushdown to read only the necessary data. 

## Setup

We will construct our own dataset to dissect. We will partition the dataset by year/month/day and then inspect a single day's data while also filtering on a column to see how Parquet allows us to read only the necessary data within a single file.

You will need `uv` (https://docs.astral.sh/uv) and Python 3.12.1 or above.

Run `uv sync` to install the dependencies.

## Tool to dissect Parquet files

We will be using the tool `parquet-tools` to dissect Parquet files. https://github.com/hangxie/parquet-tools
We will also use our own python script to see how pyarrow reads the parquet files.
For readable json output, I will be using https://jqlang.org 

On macOS, run `brew install go-parquet-tools jq` to install both. Note that there are other tools with the name `parquet-tools`, we need the one by hangxie. For other platforms, refer to the links above.

## Let's get started

This repo is accompanied by a blog which explains concepts to keep this repo simple and focused on the practicality of writing and reading Parquet files. You can read the blog here: [To be published]

## What is Parquet?

Parquet is a columnar storage format that is optimized for analytical workloads.

## Writing Parquet files

Run `uv run python main.py` to run the script. It will write the dataset as a partitioned data. Post execution, you should see the files in `data/output` directory.

Output (the first 2 rows of the table). Note that the data is random, so your values and sizes will be different:

```text
pyarrow.Table
is_gift: bool
category: string
qty: uint32
unit_price: float
ts: timestamp[ms]
name: string
id: extension<arrow.uuid>
year: uint16
month: uint8
day: uint8
----
is_gift: [[false,true]]
category: [["Category_1","Category_1"]]
qty: [[47,37]]
unit_price: [[41.4266,1.97]]
ts: [[2026-01-01 00:00:00.000,2026-01-01 00:05:00.000]]
name: [["Name_0","Name_1"]]
id: [[1E74DFB95F4B47D196AF42B8384EDFCD,98E2EB7975204BA4BF4FAB8520DF41CC]]
year: [[2026,2026]]
month: [[1,1]]
day: [[1,1]]
```

Here is what the script does:
- Generates a dataset with 50k rows and 5 categories.
- Each category has rows 5 minutes apart from each other starting from 1st Jan 2026
- Add date fields to the dataset to partition by year/month/day
- Validate the schema of the enriched dataset
- Write the dataset
- `DELTA_BINARY_PACKED` encoding is used for the timestamp column and dictionary encoding for the category column to optimize storage and performance. (Note: Encodings are discussed in the blog)
- The dataset is partitioned by year/month/day to optimize reading of data for a specific day. By default it uses hive style partitioning which results in `year=2026/month=1/day=1` type directories.
- `row_group_size` is set to 288, which is the number of rows a category has in a day (1 row every 5 minutes). This way, each row group contains a single category for almost all the days.

## Basic structure of a Parquet file

- A single Parquet file splits its data into row groups. 
- Each row group contains one column chunk for each column in the dataset.
- A column chunk contains one or more data pages which contain the actual data for that column.
- If a column is dictionary encoded, the chunk also contains a dictionary page which contains the unique values for that column. Each page also contains header information such as type, page size, crc, etc.
- A parquet file's footer contains file metadata, which also includes the metadata for each row group and column chunk. The footer also contains the schema of the dataset.

Thereby, reading a parquet file's footer is enough to know which row groups and column chunks contain the data we are looking for. This is what allows processing engines like Spark to perform predicate pushdown and read only the necessary data.

## Reading Parquet files

Run `uv run python read.py` to run the script. 

Output:

```text
Total fragments in the dataset: 35
Filtered fragments in the dataset: 1
Fragment partition expression: (((year == 2026) and (month == 1)) and (day == 1))
All row group IDs in the fragment: {0, 1, 2, 3, 4}
Skipped row groups in the fragment: {0, 1, 2, 3}
pyarrow.Table
is_gift: bool
category: string
qty: uint32
unit_price: float
ts: timestamp[ms]
name: string
id: extension<arrow.uuid>
----
is_gift: [[false,false,false]]
category: [["Category_5","Category_5","Category_5"]]
qty: [[78,52,54]]
unit_price: [[74.8167,76.9147,78.0087]]
ts: [[2026-01-01 00:00:00.000,2026-01-01 00:05:00.000,2026-01-01 00:10:00.000]]
name: [["Name_40000","Name_40001","Name_40002"]]
id: [[FBE5D33802164B0098EA4EDFFF24FBCB,22C53E8640BE4A0D8C75AA9D7F043523,C4BC0B3EF4EB4099A3FE47B4203B1CED]]
```

Here is what is happening:
- dataset is referenced to the folder `data/output` 
- `date_predicate` is defined to filter the data for a specific day. In this case, we are filtering for 1st Jan 2026. Similarly, `category_predicate` is defined to filter for category 5
- We have `35` parquet files, one each day from 1st Jan 2026 to 4th Feb 2026, thus we have `35` fragments. When we get fragments after applying the date filter, we get only 1 fragment as we are partitioning at day level.
- We then look at the row groups in that fragment, note that only the footer is required to be read for this. The file has 5 row groups.
- When we apply the category filter, only 1 row group is selected. Below we will find out why.
- `subset` only skips the row groups, it does not filter the rows. Thus, we pass `category_predicate` again in `to_table` to filter the rows within the selected row group.

## Dissecting Parquet File

All commands are to be executed from `data/output/year=2026/month=1/day=1`

Let's start by inspecting the file structure - `parquet-tools inspect order-0.parquet | jq`

Output:

```json
{
  "fileInfo": {
    "columnOrders": [
      "TYPE_DEFINED_ORDER",
      ...
    ],
    "compressedSize": 41987,
    "createdBy": "parquet-cpp-arrow version 25.0.1",
    "keyValueMetadata": [
      {
        "key": "ARROW:schema",
        "value": "..."
      }
    ],
    "numRowGroups": 5,
    "totalRows": 1440,
    "uncompressedSize": 56477,
    "version": 2
  },
  "rowGroups": [
    {
      "compressedSize": 8162,
      "fileOffset": 4,
      "index": 0,
      "numColumns": 7,
      "numRows": 288,
      "totalByteSize": 10741,
      "totalCompressedSize": 8162,
      "uncompressedSize": 10741
    },
    ...
  ]
}
```

We have 5 row groups with 288 rows each, one for each category.

Note: This is the layout for 1st Jan 2026. 10th Jan and 4th Feb are slightly different, they have row groups which contain more than one category.

Since a row group contains column chunks, let's inspect the category column which is at index 1.
Starting with the encoding statistics.

`parquet-tools inspect order-0.parquet --row-group 0 --column-chunk 1 | jq '.columnChunk.encodingStats'`

Output:

```json
[
  {
    "count": 1,
    "encoding": "PLAIN",
    "pageType": "DICTIONARY_PAGE"
  },
  {
    "count": 1,
    "encoding": "RLE_DICTIONARY",
    "pageType": "DATA_PAGE"
  }
]
```

We have two pages, a dictionary page and a data page. Let's explore the dictionary page.

`parquet-tools inspect order-0.parquet --row-group 0 --column-chunk 1 --page 0 | jq`

Output:

```json
{
  "page": {
    "index": 0,
    "offset": 85,
    "type": "DICTIONARY_PAGE",
    "compressedSize": 16,
    "uncompressedSize": 14,
    "numValues": 1,
    "encoding": "PLAIN",
    "isSorted": false
  },
  "values": [
    "Category_1"
  ]
}
```

We only have `Category_1`. Now let's look at the statistics, which are stored in the footer.

`parquet-tools inspect order-0.parquet --row-group 0 --column-chunk 1 | jq '.columnChunk.statistics'`

Output:

```json
{
  "isMaxValueExact": true,
  "isMinValueExact": true,
  "maxValue": "Category_1",
  "minValue": "Category_1",
  "nullCount": 0
}
```

Both `minValue` and `maxValue` are `Category_1`. Note that the statistics use ASCII ordering for strings, so `Category_10` would come before `Category_2`.

Now let's take a look at the statistics for row group 4 for the same column. 

`parquet-tools inspect order-0.parquet --row-group 4 --column-chunk 1 | jq '.columnChunk.statistics'`

Output:

```json
{
  "isMaxValueExact": true,
  "isMinValueExact": true,
  "maxValue": "Category_5",
  "minValue": "Category_5",
  "nullCount": 0
}
```

Here, both are `Category_5`. This is the reason when we filter by pyarrow while applying the predicate, we only need to read one row group. `Category_5` does not fall between the min and max values of the other row groups, so they are skipped just by reading the footer.

We can confirm this by looking at the dictionary page for row group 4. Pyarrow does not use the dictionary page to skip row groups, it only helps us see the contents.

`parquet-tools inspect order-0.parquet --row-group 4 --column-chunk 1 --page 0 | jq`

Output:

```json
{
  "page": {
    "index": 0,
    "offset": 33615,
    "type": "DICTIONARY_PAGE",
    "compressedSize": 16,
    "uncompressedSize": 14,
    "numValues": 1,
    "encoding": "PLAIN",
    "isSorted": false
  },
  "values": [
    "Category_5"
  ]
}
```

# Conclusion

Parquet files not only compress data efficiently by using different types of encodings, they allow for faster retrieval by allowing us to read selective contents only. Something like AWS S3 Range Request allows you to read specific range of bytes of a parquet file.


