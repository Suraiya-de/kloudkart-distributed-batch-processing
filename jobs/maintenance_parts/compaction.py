# Compacts a table: bin-packs small data files towards 128 MB, then rewrites manifests, recording each step's result.
from .stats import table_stats  # measures the table after compaction


def compact(spark, t: str, steps: dict) -> None:  # adds rewrite_data_files, after_compaction and rewrite_manifests to steps
    """Compacts small data files towards 128 MB, then rewrites manifests, storing each result in the steps dict."""
    # Bin-pack data files: needs at least 2 inputs, aims at 128 MiB files, and commits progress in parts.
    r = spark.sql(f"""CALL lake.system.rewrite_data_files(
                            table => '{t}', strategy => 'binpack',
                            options => map('min-input-files', '2',
                                           'target-file-size-bytes', '{128 * 1024 * 1024}',
                                           'partial-progress.enabled', 'true'))""").first()  # the procedure's one-row result
    steps["rewrite_data_files"] = r.asDict()  # keeps the result for the evidence file
    steps["after_compaction"] = table_stats(spark, t)  # measures the table right after compaction
    r = spark.sql(f"CALL lake.system.rewrite_manifests(table => '{t}')").first()  # one manifest per partition range
    steps["rewrite_manifests"] = r.asDict()  # keeps the result for the evidence file
