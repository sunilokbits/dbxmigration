# VW_CustomerOrderSummary: customer lifetime value, tier and engagement status
# Source: view dbo.VW_CustomerOrderSummary (T-SQL)

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Parameters
dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "default")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

# Source tables
orders = spark.table(f"{catalog}.{schema}.Orders")
customers = spark.table(f"{catalog}.{schema}.Customers")

# OrderStats
order_stats = (
    orders.filter(~F.col("Status").isin("CANCELLED", "FRAUD"))
    .groupBy("CustomerID")
    .agg(
        F.countDistinct("OrderID").alias("TotalOrders"),
        F.sum("OrderTotal").alias("LifetimeValue"),
        F.avg("OrderTotal").alias("AvgOrderValue"),
        F.min("OrderDate").alias("FirstOrderDate"),
        F.max("OrderDate").alias("LastOrderDate"),
        F.datediff(F.current_date(), F.max("OrderDate")).alias("DaysSinceLastOrder"),
        F.sum(F.when(F.col("ReturnFlag") == 1, 1).otherwise(0)).alias("TotalReturns"),
        F.countDistinct(F.year("OrderDate")).alias("ActiveYears"),
    )
)

# CustomerTier
customer_tier = order_stats.select(
    "CustomerID",
    F.when(F.col("LifetimeValue") >= 50000, "Platinum")
    .when(F.col("LifetimeValue") >= 10000, "Gold")
    .when(F.col("LifetimeValue") >= 2500, "Silver")
    .otherwise("Bronze")
    .alias("ComputedTier"),
    F.rank().over(Window.orderBy(F.col("LifetimeValue").desc())).alias("ValueRank"),
)

# Result
result_df = (
    customers.alias("c")
    .join(order_stats.alias("os"), F.col("c.CustomerID") == F.col("os.CustomerID"))
    .join(customer_tier.alias("ct"), F.col("c.CustomerID") == F.col("ct.CustomerID"))
    .filter(F.col("c.IsActive") == 1)
    .select(
        "c.CustomerID", "c.CustomerName", "c.Email", "c.Region", "c.TierLevel",
        "os.TotalOrders", "os.LifetimeValue", "os.AvgOrderValue", "os.FirstOrderDate",
        "os.LastOrderDate", "os.DaysSinceLastOrder", "os.TotalReturns", "os.ActiveYears",
        "ct.ComputedTier", "ct.ValueRank",
        F.when(F.col("os.DaysSinceLastOrder") <= 30, "Active")
        .when(F.col("os.DaysSinceLastOrder") <= 90, "At Risk")
        .when(F.col("os.DaysSinceLastOrder") <= 180, "Lapsing")
        .otherwise("Churned")
        .alias("EngagementStatus"),
        F.round(F.col("os.TotalReturns") / F.nullif(F.col("os.TotalOrders"), F.lit(0)) * 100, 2).alias("ReturnRatePct"),
    )
)
display(result_df)
