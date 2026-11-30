package com.lakehouselens.model

/** Supported open lakehouse table formats. */
enum class TableFormat {
    ICEBERG,
    DELTA,
}

/** Records how the table's active metadata entry point was discovered. */
enum class ResolutionMethod {
    EXPLICIT_METADATA,
    VERSION_HINT,
    HIGHEST_METADATA_LISTING,
    DELTA_LOG_REPLAY,
    DELTA_CRC_FAST_PATH,
}

/** Format-aware clustering/partitioning strategy used to score table layout health accurately. */
enum class TableHealthMode {
    PARTITIONED,
    LIQUID_CLUSTERED,
    Z_ORDERED,
    UNPARTITIONED,
}
