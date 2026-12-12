"""Shared PySpark session builder and cross-platform Parquet I/O helpers."""

from __future__ import annotations

import os
import shutil
from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pyspark
from pyspark.sql import DataFrame, SparkSession


def _has_winutils() -> bool:
    """Return True if HADOOP_HOME/bin/winutils.exe is available on Windows."""
    if os.name != "nt":
        return True
    hadoop_home = os.environ.get("HADOOP_HOME", "")
    return bool(hadoop_home and (Path(hadoop_home) / "bin" / "winutils.exe").exists())


def build_spark_session(app_name: str, master: str = "local[*]") -> SparkSession:
    """Create a configured SparkSession, overriding stale SPARK_HOME if needed."""
    os.environ["SPARK_HOME"] = os.path.dirname(pyspark.__file__)
    builder = (
        SparkSession.builder.master(master)
        .appName(app_name)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.shuffle.partitions", "8")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_bronze_csv(spark: SparkSession, csv_path: Path) -> DataFrame:
    """Read a raw Bronze CSV safely handling quoted multi-line strings."""
    return spark.read.csv(
        str(csv_path),
        header=True,
        inferSchema=False,
        multiLine=True,
        escape='"',
        quote='"',
    )


def write_parquet(
    df: DataFrame,
    output_dir: Path,
    partition_cols: list[str] | None = None,
) -> int:
    """Write a Spark DataFrame as Parquet, using PyArrow fallback on Windows without winutils."""
    row_count = df.count()
    if _has_winutils():
        writer = df.write.mode("overwrite")
        if partition_cols:
            writer = writer.partitionBy(*partition_cols)
        writer.parquet(str(output_dir))
        return row_count

    if output_dir.exists():
        shutil.rmtree(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    pdf = df.toPandas()
    table = pa.Table.from_pandas(pdf, preserve_index=False)
    if partition_cols:
        pq.write_to_dataset(
            table,
            root_path=str(output_dir),
            partition_cols=partition_cols,
            compression="snappy",
        )
    else:
        pq.write_table(table, str(output_dir / "part-00000.snappy.parquet"), compression="snappy")
    return row_count


def read_parquet(spark: SparkSession, input_dir: Path) -> DataFrame:
    """Read Parquet dataset into a Spark DataFrame (supports Windows without winutils)."""
    if _has_winutils():
        return spark.read.parquet(str(input_dir))

    dataset = ds.dataset(str(input_dir), format="parquet", partitioning="hive")
    pdf = dataset.to_table().to_pandas()
    if pdf.empty:
        raise ValueError(f"Parquet dataset is empty: {input_dir}")
    return spark.createDataFrame(pdf)
