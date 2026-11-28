"""Download the Olist dataset from Kaggle into data/source/.

    python scripts/download_data.py

kagglehub caches the download (~45 MB zip) under ~/.cache/kagglehub; this script copies the
9 CSVs the pipeline reads into data/source/. Public dataset, licence CC BY-NC-SA 4.0:
https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce
"""
import shutil
import sys
from pathlib import Path

import kagglehub

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.simulator.replay import SOURCE_FILES  # noqa: E402

TARGET = Path(__file__).resolve().parents[1] / "data" / "source"


def main() -> None:
    path = Path(kagglehub.dataset_download("olistbr/brazilian-ecommerce"))
    print("Path to dataset files:", path)
    TARGET.mkdir(parents=True, exist_ok=True)
    for file_name in SOURCE_FILES.values():
        source = next(path.rglob(file_name), None)
        if source is None:
            raise SystemExit(f"{file_name} not found in {path}")
        shutil.copy2(source, TARGET / file_name)
        print(f"  {file_name:42s} -> data/source/")
    print("Done. Next: python -m src.batch_pipeline.run_batch backfill")


if __name__ == "__main__":
    main()
