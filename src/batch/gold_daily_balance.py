from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Same debit rule as the account consumer and the spend job.
DEBIT_TYPES = ["VYDAJ", "VYBER"]
CREDIT_TYPES = ["PRIJEM"]


def daily_balances(silver: DataFrame) -> DataFrame:
    """One row per account and day: transaction count, debit and credit totals, closing balance."""
    is_debit = F.col("type").isin(DEBIT_TYPES)
    is_credit = F.col("type").isin(CREDIT_TYPES)
    position_in_day = F.struct("created_at", "trans_id")
    return silver.groupBy("event_date", "account_id").agg(
        F.count("*").alias("tx_count"),
        F.sum(F.when(is_debit, F.col("amount")).otherwise(0)).alias("debit_total"),
        F.sum(F.when(is_credit, F.col("amount")).otherwise(0)).alias("credit_total"),
        F.max_by("balance", position_in_day).alias("closing_balance"),
    )
