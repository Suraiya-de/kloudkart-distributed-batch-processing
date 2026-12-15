# The "tuned" production profile: each setting measured in runtime_report.md section 3; skew in ADR-004.

TUNED = {  # setting name -> value for the production profile
    "spark.sql.adaptive.enabled": "true",  # adaptive query execution on
    # No Python UDFs and no caching of large data: give execution (sorts,
    # aggregates) more of the 4 GB heap than the 0.6 default (runtime_report.md §3).
    "spark.memory.fraction": "0.75",  # larger share of heap for execution memory
    # Shuffle and spill files: zstd instead of lz4 roughly halves the
    # ~10 GB of temporary disk a full rebuild writes (laptop disk, runtime_report.md §3).
    "spark.io.compression.codec": "zstd",  # compress shuffle and spill files with zstd
    # Start wide enough that no shuffle partition spills, let AQE merge.
    "spark.sql.shuffle.partitions": "64",  # start with many shuffle partitions
    "spark.sql.adaptive.coalescePartitions.enabled": "true",  # let AQE merge small partitions
    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "128m",  # target partition size after merging
    "spark.sql.adaptive.coalescePartitions.minPartitionSize": "16m",  # never merge below this size
    "spark.sql.adaptive.skewJoin.enabled": "true",  # split skewed join partitions
    # The catalogue (1,200 rows) and promotion calendar are always broadcast.
    "spark.sql.autoBroadcastJoinThreshold": "32m",  # broadcast small tables
    # The jobs pass an explicit list of ~9,200 validated files. Above this
    # threshold Spark lists them with a distributed job, one task per file
    # (measured: minutes); below it the driver stats them directly.
    "spark.sql.sources.parallelPartitionDiscovery.threshold": "100000",  # list files on the driver
    # Many tiny micro-batch files: pack several into one read task.
    "spark.sql.files.maxPartitionBytes": "128m",  # pack small files into one read task
    "spark.sql.files.openCostInBytes": "1m",  # cost of opening a file when packing
    # Iceberg: vectorised Parquet reads, and the planner may split files.
    "spark.sql.iceberg.vectorization.enabled": "true",  # vectorised Iceberg reads
    "spark.sql.parquet.columnarReaderBatchSize": "4096",  # rows per vectorised batch
}  # end of the tuned profile
