from pyspark.sql.functions import (
    col, lead, collect_set,lower,to_date,
    array_contains, size, sum as _sum
)
from pyspark.sql.window import Window




class AirpodsAfterIphoneTransformer:
    def transform(self, dfs):
        tx = dfs["transactionDF"]
        customers = dfs["customerDF"]

        # Convert transaction_date to date
        tx = tx.withColumn("transaction_date", to_date(col("transaction_date"), "yyyy-MM-dd"))

        # Lowercase product names
        tx = tx.withColumn("product_name_lower", lower(col("product_name")))

        # Window to get next product for each customer
        window = Window.partitionBy("customer_id").orderBy("transaction_date")
        tx = tx.withColumn("next_product_lower", lower(lead("product_name").over(window)))

        # Debug
        print("===== Debug: Transactions with next product =====")
        tx.select("customer_id", "product_name_lower", "next_product_lower", "transaction_date").show(truncate=False)

        # Filter iPhone -> AirPods sequence
        filtered = tx.filter(
            (col("product_name_lower").contains("iphone")) &
            (col("next_product_lower").contains("airpods"))
        )

        # Debug
        print("===== Debug: Filtered rows =====")
        filtered.show(truncate=False)
        print(f"Number of customers with iPhone -> AirPods sequence: {filtered.select('customer_id').distinct().count()}")

        # Join with customers
        result = filtered.join(customers, "customer_id") \
                         .select("customer_id", "customer_name", "location")

        return result


class OnlyAirpodsAndIphoneTransformer:
    def transform(self, dfs):
        tx = dfs["transactionDF"]
        products = dfs["productDF"]
        customers = dfs["customerDF"]

        tx = tx.join(products, tx.product_name == products.product_name, "inner")\
       .drop(products.product_name)  # keep only tx.product_name


        grouped = tx.groupBy("customer_id").agg(
            collect_set("product_name").alias("products")
        )

        filtered = grouped.filter(
            (array_contains(col("products"), "iPhone")) &
            (array_contains(col("products"), "AirPods")) &
            (size(col("products")) == 2)
        )

        return filtered.join(customers, "customer_id") \
            .select("customer_id", "customer_name", "location")


class TopSellingProductsTransformer:
    def transform(self, dfs):
        tx = dfs["transactionDF"]
        products = dfs["productDF"]

        tx = tx.join(products, tx.product_name == products.product_name, "inner")\
       .drop(products.product_name)  # keep only tx.product_name



        revenueDF = tx.groupBy(
            "category", "product_name"
        ).agg(
            _sum("price").alias("total_revenue")
        )

        return revenueDF
