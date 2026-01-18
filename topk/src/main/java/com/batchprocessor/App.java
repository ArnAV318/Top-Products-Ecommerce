package com.batchprocessor;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.desc;
import static org.apache.spark.sql.functions.row_number;
import static org.apache.spark.sql.functions.sum;

public class App {
    public static void main(String[] args) {
        // Initialize Spark Session with MinIO (S3A) configurations
        SparkSession spark = SparkSession.builder()
                .appName("TopKBatchProcessor")
                .master("local[*]")
                // Connection Settings
                .config("spark.hadoop.fs.s3a.endpoint", "http://127.0.0.1:9000")
                .config("spark.hadoop.fs.s3a.access.key", "admin")
                .config("spark.hadoop.fs.s3a.secret.key", "password")

                // Essential for MinIO
                .config("spark.hadoop.fs.s3a.path.style.access", "true")
                .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

                // Force Spark to use the provided keys instead of looking for AWS environment
                // variables
                .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")

                // Disable SSL for local testing
                .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
                .getOrCreate();

        try {
            // 1. Read Order Items from MinIO
            String itemsPath = "s3a://orders-data/topics/dbserver1.shop.order_items/partition=0/*.parquet";
            Dataset<Row> rawItems = spark.read().parquet(itemsPath);
            long rawCount = rawItems.count();
            System.out.println("========================================");
            System.out.println("RAW RECORDS LOADED: " + rawCount);
            System.out.println("========================================");

            if (rawCount == 0) {
                System.out.println("STOPPING: No data found in the source path.");
                return;
            }

            Dataset<Row> latestItems = rawItems.dropDuplicates("item_id");

            // 3. Aggregate: Count units sold by product_id
            Dataset<Row> salesReport = latestItems.groupBy("product_id")
                    .agg(sum("quantity").as("total_units_sold"))
                    .orderBy(desc("total_units_sold"));

            // 4. Output results
            salesReport.show();

            // Optional: Save the report back to MinIO as a "Summary" folder
            salesReport.write().mode("overwrite").parquet("s3a://orders-data/reports/sales_by_product");

            spark.stop();
        } catch (Exception e) {
            System.err.println(">>> Error connecting to MinIO: " + e.getMessage());
        } finally {
            spark.stop();
        }
    }
}