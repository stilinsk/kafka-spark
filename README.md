# kafka-spark

```
version: "3.9"

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.0
    container_name: zookeeper
    ports:
      - "2181:2181"
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    networks:
      - kafka-network

  broker:
    image: confluentinc/cp-kafka:7.4.0
    container_name: broker
    depends_on:
      - zookeeper
    ports:
      - "9093:9093"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: "zookeeper:2181"
      KAFKA_LISTENERS: "PLAINTEXT://0.0.0.0:9093,PLAINTEXT_INTERNAL://broker:29093"
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://localhost:9093,PLAINTEXT_INTERNAL://broker:29093"
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "PLAINTEXT:PLAINTEXT,PLAINTEXT_INTERNAL:PLAINTEXT"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    networks:
      - kafka-network

  postgres:
    image: postgres:15
    container_name: postgres
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: reviews
    ports:
      - "5432:5432"
    volumes:
      - ./init.sql:/docker-entrypoint-initdb.d/init.sql
    networks:
      - kafka-network

  spark-master:
    image: bitnami/spark:3.5.0
    container_name: spark-master
    ports:
      - "8080:8080"
      - "7077:7077"
    environment:
      - SPARK_MODE=master
    volumes:
      - type: bind
        source: ./stream_job.py
        target: /app/stream_job.py
    networks:
      - kafka-network

  spark-worker:
    image: bitnami/spark:3.5.0
    container_name: spark-worker
    depends_on:
      - spark-master
    environment:
      - SPARK_MODE=worker
      - SPARK_MASTER_URL=spark://spark-master:7077
    networks:
      - kafka-network

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    ports:
      - "9000:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: broker:29093
      KAFKA_CLUSTERS_0_ZOOKEEPER: zookeeper:2181
    depends_on:
      - broker
    networks:
      - kafka-network

networks:
  kafka-network:
    driver: bridge

```
```
CREATE TABLE IF NOT EXISTS product_transactions (
    transaction_id VARCHAR(255) PRIMARY KEY,
    product_id VARCHAR(255),
    product_name VARCHAR(255),
    customer_id VARCHAR(255),
    city VARCHAR(255),
    region VARCHAR(255),
    transaction_date TIMESTAMP,
    product_price DECIMAL(10, 2),
    product_quantity INTEGER,
    total_amount DECIMAL(10, 2),
    customer_value_category VARCHAR(50),
    payment_method VARCHAR(255),
    processing_time TIMESTAMP
);

```
```
import json
import random
import time
from faker import Faker
from confluent_kafka import Producer
from datetime import datetime

fake = Faker()

def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    else:
        print(f"Delivered to {msg.topic()}")

def create_transaction():
    product_price = round(random.uniform(1, 2000), 2)  # Updated range
    product_quantity = random.randint(1, 10)
    total_amount = round(product_price * product_quantity, 2)

    # Determine customer value category
    if total_amount > 10000:
        customer_value_category = "high-value"
    elif total_amount >= 5000:
        customer_value_category = "middle-value"
    else:
        customer_value_category = "low-value"

    return {
        "transaction_id": fake.uuid4(),
        "product_id": fake.uuid4(),
        "product_name": random.choice(
            ['iphone', 'tecno', 'itel', 'samsung', 'redmi', 'nokia', 'huawei', 'xiaomi', 'google']
        ),
        "customer_id": fake.uuid4(),
        "city": random.choice(['nakuru', 'mombasa', 'thika', 'eldoret', 'nairobi', 'kisumu', 'kisii']),
        "region": random.choice(['central', 'north', 'east', 'west', 'south']),
        "transaction_date": datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%S.%f%z'),
        "product_price": product_price,
        "product_quantity": product_quantity,
        "total_amount": total_amount,
        "customer_value_category": customer_value_category,
        "payment_method": random.choice(['m-pesa', 'fuliza', 'hustler fund', 'cash', 'credit card'])
    }

def main():
    producer = Producer({"bootstrap.servers": "localhost:9093"})

    while True:
        transaction_data = create_transaction()

        producer.produce(
            topic="transaction",  # Topic name updated
            key=str(transaction_data["transaction_id"]),
            value=json.dumps(transaction_data),
            callback=delivery_report
        )
        producer.poll(0)
        time.sleep(5)

if __name__ == "__main__":
    main()

```

```
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("KafkaSparkStreaming")

def create_spark_session():
    """Create and configure Spark session"""
    return SparkSession.builder \
        .appName("KafkaSparkStreaming") \
        .config("spark.jars.packages", 
               "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
               "org.apache.kafka:kafka-clients:3.5.0,"
               "org.postgresql:postgresql:42.7.3") \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoints") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()

# Schema for the transaction data 
schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("product_id", StringType()),
    StructField("product_name", StringType()),
    StructField("customer_id", StringType()),
    StructField("city", StringType()),
    StructField("region", StringType()),
    StructField("transaction_date", StringType()),
    StructField("product_price", DoubleType()),
    StructField("product_quantity", IntegerType()),
    StructField("total_amount", DoubleType()),
    StructField("customer_value_category", StringType()),
    StructField("payment_method", StringType())
])

def process_stream(spark):
    """Process the Kafka stream"""
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "broker:29093") \
        .option("subscribe", "transaction") \
        .option("startingOffsets", "latest") \
        .load()

    return kafka_df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*") \
     .withColumn("transaction_date", to_timestamp(col("transaction_date"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS")) \
     .withColumn("processing_time", current_timestamp())

def write_to_postgres(batch_df, batch_id):
    """Write batch DataFrame to PostgreSQL"""
    try:
        batch_df.write \
            .format("jdbc") \
            .option("url", "jdbc:postgresql://postgres:5432/reviews") \
            .option("dbtable", "product_transactions") \
            .option("user", "postgres") \
            .option("password", "postgres") \
            .option("driver", "org.postgresql.Driver") \
            .mode("append") \
            .save()
        logger.info(f"Successfully wrote batch {batch_id} to PostgreSQL")
    except Exception as e:
        logger.error(f"Failed to write batch {batch_id}: {e}")

if __name__ == "__main__":
    try:
        spark = create_spark_session()
        result_df = process_stream(spark)
        
        query = result_df.writeStream \
            .foreachBatch(write_to_postgres) \
            .outputMode("append") \
            .start()
        
        logger.info("Streaming application started")
        query.awaitTermination()
    except Exception as e:
        logger.error(f"Application failed: {e}")
        raise
    finally:
        spark.stop()
        logger.info("Spark session stopped")
```


