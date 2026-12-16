# Creates, fills, measures and drops one throw-away Iceberg table per layout variant.
import time  # write timing

from .measure import measure  # query timing
from .settings import NS, VARIANTS  # namespace and the variants
from .shape import table_shape  # file count and size


def create_table(spark, s, t, part, order, codec, mb) -> None:  # creates an empty variant table with the layout's properties
    """Creates an empty Iceberg table with one variant's partitioning, compression, file size and write order."""
    # CREATE TABLE statement as single-line pieces.
    spark.sql(f"CREATE TABLE {t} USING iceberg {part}\n"  # table name, format and partition clause
              "                TBLPROPERTIES ('format-version'='2',\n"  # start of the property list
              f"                  'write.parquet.compression-codec'='{codec}',\n"  # compression codec
              f"                  'write.target-file-size-bytes'='{mb * 1024 * 1024}',\n"  # target file size in bytes
              f"                  'write.distribution-mode'='{'range' if order else 'hash'}')\n"  # range when sorted, else hash
              f"                AS SELECT * FROM {s.table('events')} WHERE false")  # empty copy of the events schema
    if order:  # sorted variants also get a write order
        spark.sql(f"ALTER TABLE {t} WRITE ORDERED BY {order}")  # sort within files by these columns


def run_variants(spark, s, app_id, only, report, sample, q90, promo) -> None:  # fills report["variants"]
    """Builds, fills, measures and drops each selected layout variant table, adding its results to the report."""
    for name, (part, order, codec, mb, desc) in VARIANTS.items():  # every layout variant
        if only is not None and name not in only:  # not selected with --only
            continue  # skip it
        t = f"{NS}.{name}"  # the variant's table name
        spark.sql(f"DROP TABLE IF EXISTS {t} PURGE")  # remove leftovers of an earlier run
        create_table(spark, s, t, part, order, codec, mb)  # create it with this layout
        spark.sparkContext.setJobGroup(f"write:{name}", "write", True)  # tag the write jobs
        t0 = time.time()  # start of the write
        sample.writeTo(t).append()  # copy the sample into the table
        write_s = round(time.time() - t0, 1)  # seconds the write took
        shape = table_shape(spark, t)  # resulting files and bytes
        print(f"{name}: wrote {shape} in {write_s}s", flush=True)  # progress line
        report["variants"][name] = {"description": desc, "shape": shape,  # store what was measured
                                    "write_s": write_s,  # write time
                                    "queries": measure(spark, app_id, name, spark.table(t), q90, promo)}  # query figures
        spark.sql(f"DROP TABLE {t} PURGE")    # one copy on disk at a time
