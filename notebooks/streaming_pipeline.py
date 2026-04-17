
# PATCHIT: reset incompatible checkpoint to allow schema evolution
import subprocess
# Step 1: delete stale checkpoint
dbutils.fs.rm('dbfs:/checkpoints/silver_events', recurse=True)
print(f'PATCHIT: cleared checkpoint at dbfs:/checkpoints/silver_events')
# Step 2: restart streaming with schema merge enabled
(
    spark.readStream
    .format('delta')
    .option('mergeSchema', 'true')
    .load(input_path)
    .writeStream
    .option('checkpointLocation', 'dbfs:/checkpoints/silver_events')
    .outputMode('append')
    .start(output_path)
)
