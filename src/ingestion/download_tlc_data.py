import os
import sys
import urllib.request
import pandas as pd

# Define months to download (Jan to April 2023)
MONTHS = ['01', '02', '03', '04']
YEAR = '2023'
BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{}-{}.parquet"

# Directories
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
DATA_DIR = os.path.join(PROJECT_ROOT, 'data', 'raw')
os.makedirs(DATA_DIR, exist_ok=True)


def _progress_hook(block_num, block_size, total_size):
    """Display download progress."""
    downloaded = block_num * block_size
    if total_size > 0:
        percent = min(downloaded / total_size * 100, 100)
        mb_done = downloaded / (1024 * 1024)
        mb_total = total_size / (1024 * 1024)
        sys.stdout.write(f"\r  Progress: {percent:5.1f}% ({mb_done:.1f}/{mb_total:.1f} MB)")
        sys.stdout.flush()
    else:
        mb_done = downloaded / (1024 * 1024)
        sys.stdout.write(f"\r  Downloaded: {mb_done:.1f} MB")
        sys.stdout.flush()


def download_and_convert():
    print("=" * 60)
    print("  NYC Taxi Data Download Pipeline")
    print("=" * 60)
    total_size_mb = 0

    for month in MONTHS:
        url = BASE_URL.format(YEAR, month)
        parquet_path = os.path.join(DATA_DIR, f"yellow_tripdata_{YEAR}-{month}.parquet")
        csv_path = os.path.join(DATA_DIR, f"yellow_tripdata_{YEAR}-{month}.csv")

        print(f"\n--- Processing {YEAR}-{month} ---")

        if os.path.exists(csv_path):
            file_size = os.path.getsize(csv_path) / (1024 * 1024)
            # If CSV is too small, it's likely corrupted — re-download
            if file_size < 50:
                print(f"  CSV exists but only {file_size:.1f} MB — likely corrupted, re-downloading...")
                os.remove(csv_path)
            else:
                print(f"  CSV already exists ({file_size:.1f} MB), skipping.")
                total_size_mb += file_size
                continue

        # 1. Download Parquet
        if not os.path.exists(parquet_path):
            print(f"  Downloading from TLC servers...")
            try:
                urllib.request.urlretrieve(url, parquet_path, reporthook=_progress_hook)
                print()  # newline after progress
                pq_size = os.path.getsize(parquet_path) / (1024 * 1024)
                print(f"  Downloaded parquet: {pq_size:.1f} MB")
            except Exception as e:
                print(f"\n  ERROR downloading {url}: {e}")
                if os.path.exists(parquet_path):
                    os.remove(parquet_path)
                continue
        else:
            print("  Parquet file already exists.")

        # 2. Convert to raw CSV to fulfill the "raw text dataset" requirement for the project
        print("  Converting Parquet -> CSV (this takes a minute for large files)...")
        try:
            df = pd.read_parquet(parquet_path)
            df.to_csv(csv_path, index=False)
            print(f"  Converted to CSV: {csv_path}")

            # Remove parquet to save space
            os.remove(parquet_path)
        except Exception as e:
            print(f"  ERROR converting: {e}")
            continue

        file_size = os.path.getsize(csv_path) / (1024 * 1024)
        print(f"  CSV Size: {file_size:.1f} MB")
        total_size_mb += file_size

    print(f"\n{'=' * 60}")
    print(f"  Total Raw Data Size: {total_size_mb:.1f} MB")
    if total_size_mb > 500:
        print("  SUCCESS: Dataset size exceeds the 500 MB minimum requirement!")
    else:
        print("  WARNING: Dataset is smaller than 500 MB. Consider downloading more months.")
    print("=" * 60)


if __name__ == "__main__":
    download_and_convert()
