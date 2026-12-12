#!/usr/bin/env bash
# Local stress profile. Use only with isolated topics, tables and checkpoints.
# A RocksDB checkpoint cannot be shared with another state store provider.
set -euo pipefail
cd "$(dirname "$0")/.."
args=()
for config in code_etl/cdc/config/cdc_*.yml; do
    args+=(--config "$config")
done

# Keep the cache larger than the combined write buffers across state stores.
exec /opt/spark/bin/spark-submit \
    --master 'local[8]' --driver-memory 4200m --name stress_seven \
    --conf spark.scheduler.mode=FAIR \
    --conf spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=10 \
    --conf spark.sql.streaming.stateStore.providerClass=org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider \
    --conf spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage=true \
    --conf spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB=1536 \
    --conf spark.sql.streaming.stateStore.rocksdb.writeBufferSizeMB=16 \
    --conf spark.sql.streaming.stateStore.rocksdb.maxWriteBufferNumber=3 \
    --conf spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled=true \
    code_etl/cdc/base_job/cdc_streaming.py --trigger '5 seconds' "${args[@]}"
