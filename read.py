from pathlib import Path

import pyarrow.dataset as ds

OUTPUT_DIR = Path(__file__).parent / "data" / "output"

dataset = ds.dataset(OUTPUT_DIR, format="parquet", partitioning="hive")

date_predicate = (ds.field("year") == 2026) & (ds.field("month") == 1) & (ds.field("day") == 1)
category_predicate = ds.field("category") == "Category_5"

all_fragments = list(dataset.get_fragments())
print(f"Total fragments in the dataset: {len(all_fragments)}") # 35 (31 days in Jan + 4 days in Feb)

filtered_fragments = list(dataset.get_fragments(filter=date_predicate))
print(f"Filtered fragments in the dataset: {len(filtered_fragments)}") # 1

fragment = filtered_fragments[0]
print(f"Fragment partition expression: {fragment.partition_expression}") # year=2026/month=1/day=1

all_row_group_ids = set(rg.id for rg in fragment.row_groups)
print(f"All row group IDs in the fragment: {all_row_group_ids}") # {0, 1, 2, 3, 4}

subset = fragment.subset(filter=category_predicate)
selected_row_group_ids = set(rg.id for rg in subset.row_groups)
print("Skipped row groups in the fragment:", all_row_group_ids - selected_row_group_ids) # {0, 1, 2, 3}

# subset only skips row groups, the filter is needed again to filter the rows
subset_table = subset.to_table(filter=category_predicate)
print(subset_table[:3])