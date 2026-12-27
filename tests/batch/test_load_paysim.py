from pyspark.sql import SparkSession

from batch.load_paysim import HOURS_PER_COPY, SCHEMA, copy_paysim

ROWS = [
    (1, "PAYMENT", 9839.64, "C1", 170136.0, 160296.36, "M1", 0.0, 0.0, 0, 0),
    (1, "TRANSFER", 181.0, "C2", 181.0, 0.0, "C3", 0.0, 0.0, 1, 0),
    (2, "CASH_OUT", 229133.94, "C4", 15325.0, 0.0, "C5", 5083.0, 51513.44, 0, 0),
]


def test_copies_share_no_ids_or_accounts(spark: SparkSession) -> None:
    source = spark.createDataFrame(ROWS, SCHEMA)
    copied = copy_paysim(source, copies=2).collect()
    first = [row for row in copied if row.copy_no == 0]
    second = [row for row in copied if row.copy_no == 1]

    assert len(copied) == 6
    assert len({row.trans_id for row in copied}) == 6
    assert not {row.name_orig for row in first} & {row.name_orig for row in second}
    assert sorted(row.step for row in second) == [s + HOURS_PER_COPY for s in (1, 1, 2)]
