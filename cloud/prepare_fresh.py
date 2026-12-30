"""Verify the exact Kaggle candidate release and profile the two approved splits."""
import hashlib
from pathlib import Path
import shutil
import tempfile
import zipfile
import duckdb
from run_fresh import HASHES


def profile():
    path = Path("data/candidates")
    for name, expected in HASHES.items():
        dest = path / (name+".parquet")
        if not dest.exists():
            with zipfile.ZipFile(path / "freshretailnet-50k.zip") as archive, tempfile.TemporaryDirectory(dir=path) as tmp:
                if archive.getinfo(dest.name).file_size > 150_000_000:
                    raise ValueError("Unexpected file size")
                staged = Path(tmp)/dest.name
                with archive.open(dest.name) as source, staged.open("xb") as out:
                    shutil.copyfileobj(source,out)
                with staged.open("rb") as stream:
                    if hashlib.file_digest(stream,"sha256").hexdigest()!=expected:
                        raise ValueError("Review changed Kaggle release")
                staged.rename(dest)
        with dest.open("rb") as stream:
            if hashlib.file_digest(stream,"sha256").hexdigest()!=expected:
                raise ValueError("Unexpected Parquet digest")
    with duckdb.connect(config={"threads":"2","memory_limit":"768MB"}) as db:
        db.read_parquet([str(path/(s+".parquet")) for s in HASHES]).create_view("days")
        result=db.execute("""SELECT count(*),count(distinct(store_id,product_id,dt)),
            count(distinct store_id),count(distinct product_id),count(distinct city_id),
            count(distinct (store_id,product_id)),sum(len(hours_sale)),
            count(*) FILTER(WHERE coalesce(list_count(hours_sale),0)<>24
                OR coalesce(list_count(hours_stock_status),0)<>24
                OR stock_hour6_22_cnt IS DISTINCT FROM list_sum(hours_stock_status[7:22]))
            FROM days""").fetchone()
        if result!=(4850000,4850000,898,865,18,50000,116400000,0):
            raise ValueError(result)
        print("Validated counts and daytime window",result)


if __name__=="__main__":
    profile()
