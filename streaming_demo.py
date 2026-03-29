# coding: utf-8
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# ========== 1. 创建 Spark Session ==========
spark = SparkSession.builder \
    .appName("RapidAccelerationDetector") \
    .master("local[2]") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")  # 减少日志输出

# ========== 2. 定义数据格式 ==========
# 模拟的车辆数据：vehicle_id, timestamp(毫秒), speed(km/h)
schema = StructType([
    StructField("vehicle_id", StringType()),
    StructField("timestamp", LongType()),
    StructField("speed", IntegerType())
])

# ========== 3. 模拟实时数据流 ==========
# 使用 socket 作为数据源，方便你手动输入测试
# 另开一个终端执行: nc -lk 9999
socket_stream = spark.readStream \
    .format("socket") \
    .option("host", "localhost") \
    .option("port", 9999) \
    .load() \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

# ========== 4. 添加时间戳处理和水印 ==========
# 将 timestamp 转为 Spark 的时间类型，并设置水印（允许2秒乱序）
stream_with_watermark = socket_stream \
    .withColumn("event_time", from_unixtime(col("timestamp") / 1000).cast("timestamp")) \
    .withWatermark("event_time", "2 seconds")

# ========== 5. 核心逻辑：使用窗口检测急加速 ==========
# 方案：滑动窗口（窗口10秒，滑动5秒），计算窗口内车速的最大最小值差异
acceleration_check = stream_with_watermark \
    .groupBy(
        col("vehicle_id"),
        window(col("event_time"), "10 seconds", "5 seconds")
    ) \
    .agg(
        first("speed").alias("start_speed"),
        last("speed").alias("end_speed"),
        collect_list("speed").alias("speed_list")
    ) \
    .withColumn("speed_diff", col("end_speed") - col("start_speed")) \
    .filter(col("speed_diff") >= 20) \
    .select(
        col("vehicle_id"),
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("start_speed"),
        col("end_speed"),
        col("speed_diff"),
        concat(lit("⚠️ 急加速! 车辆 "), col("vehicle_id"),
               lit(" 在窗口内车速从 "), col("start_speed").cast("string"),
               lit(" km/h 升至 "), col("end_speed").cast("string"),
               lit(" km/h (差值="), col("speed_diff").cast("string"), lit(")")) \
            .alias("alert")
    )

# ========== 6. 输出到控制台 ==========
query = acceleration_check.writeStream \
    .outputMode("append") \
    .format("console") \
    .trigger(processingTime="5 seconds") \
    .start()

print("=" * 60)
print("✅ 流处理已启动！")
print("请在另一个终端执行: nc -lk 9999")
print("然后粘贴以下格式的数据（每行一条JSON）：")
print('{"vehicle_id": "001", "timestamp": 1732694400000, "speed": 50}')
print('{"vehicle_id": "001", "timestamp": 1732694403000, "speed": 80}')
print("=" * 60)

query.awaitTermination()