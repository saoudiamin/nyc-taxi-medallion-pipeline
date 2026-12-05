import pyarrow.parquet as pq
import pandas as pd
from pathlib import Path

# Project root
project_root = Path(__file__).resolve().parents[2]

# File paths
parquet_file = project_root / "data" / "raw" / "yellow_tripdata_2025-01.parquet"
csv_file = project_root / "data" / "processed" / "yellow_tripdata_2025-01.csv"

# Create processed folder
csv_file.parent.mkdir(parents=True, exist_ok=True)

print("Project:", project_root)
print("Parquet exists:", parquet_file.exists())
print("Parquet path:", parquet_file)

if parquet_file.exists():
    print("Lecture du fichier Parquet...")
    df = pq.read_table(parquet_file).to_pandas()

    print("Conversion en CSV...")
    df.to_csv(csv_file, index=False)

    print("CSV prêt:", csv_file)
else:
    print("ERROR: Parquet file not found!")