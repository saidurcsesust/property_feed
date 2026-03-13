import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    LongType, StringType, DoubleType
)

from main import (
    _make_slug,
    add_data_quality_flag,
    enrich_columns,
)


@pytest.fixture(scope="session")
def spark():
    """Create a local SparkSession shared across all tests."""
    session = (
        SparkSession.builder
        .appName("TestPropertyFeedPipeline")
        .master("local[1]")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


class TestPropertyFeedPipeline:

    # enrich_columns now expects: source_id, property_name, raw_city,
    # raw_currency, raw_country, star_rating_raw, review_score_raw
    JOINED_SCHEMA = StructType([
        StructField("source_id",        LongType(),   True),
        StructField("property_name",    StringType(), True),
        StructField("raw_city",         StringType(), True),
        StructField("raw_currency",     StringType(), True),
        StructField("raw_country",      StringType(), True),
        StructField("star_rating_raw",  DoubleType(), True),
        StructField("review_score_raw", DoubleType(), True),
    ])

    REQUIRED_COLS = [
        "id", "feed_provider_id", "property_name", "property_slug",
        "country_code", "currency", "usd_price", "star_rating",
        "review_score", "published",
    ]

    def make_joined_df(self, spark, rows):
        """Build a joined DataFrame for enrich_columns tests."""
        return spark.createDataFrame(rows, self.JOINED_SCHEMA)

    def get_output(self, spark, row):
        """Run enrich_columns on a single row and return the result."""
        return enrich_columns(self.make_joined_df(spark, [row])).collect()[0]

    # Slug

    def test_slug(self, spark):
        """Slug is lowercased, punctuation removed, spaces become dashes."""
        df = spark.createDataFrame([
            ("Anvil Barn Bainbridge",),
            ("LAKE  SIDE & Retreat!",),
            ("anvil_barn",),
        ], ["name"])

        df2 = df.withColumn("slug", _make_slug(F.col("name")))
        rows = df2.collect()
        slugs = [row["slug"] for row in rows]
        assert slugs == ["anvil-barn-bainbridge", "lake-side-retreat", "anvil-barn"]

    def test_slug_null(self, spark):
        """Null input returns null slug."""
        schema = StructType([StructField("name", StringType(), True)])

        df = spark.createDataFrame([(None,)], schema).select(
            F.col("name").cast("string")
        )
        result = df.withColumn("slug", _make_slug(F.col("name"))).collect()[0]["slug"]
        assert result is None

    # Output columns

    def test_id(self, spark):
        """id gets GEN- prefix; feed_provider_id is source_id as string."""
        row = self.get_output(spark, (3005942, "Anvil Barn", "London", "GBP", "gb", 4.0, 9.0))
        assert row["id"] == "GEN-3005942"
        assert row["feed_provider_id"] == "3005942"

    def test_country_code(self, spark):
        """raw_country is uppercased to country_code."""
        row = self.get_output(spark, (1, "Anvil Barn", "London", "GBP", "gb", 4.0, 9.0))
        assert row["country_code"] == "GB"

    def test_currency(self, spark):
        """Null currency defaults to USD; existing currency is preserved."""
        row_null = self.get_output(spark, (1, "Test", "Paris", None,  "us", 4.0, 9.0))
        row_set  = self.get_output(spark, (1, "Test", "Paris", "GBP", "gb", 4.0, 9.0))
        assert row_null["currency"] == "USD"
        assert row_set["currency"]  == "GBP"

    def test_published_always_true(self, spark):
        """published is always True."""
        row = self.get_output(spark, (1, "Test", "Berlin", "GBP", "gb", 4.0, 9.0))
        assert row["published"] is True

    # Left join

    def test_left_join(self, spark):
        schema_a = StructType([
            StructField("source_id",        LongType(),   True),
            StructField("property_name",    StringType(), True),
            StructField("raw_city",         StringType(), True),
            StructField("raw_currency",     StringType(), True),
            StructField("raw_country",      StringType(), True),
            StructField("star_rating_raw",  DoubleType(), True),
            StructField("review_score_raw", DoubleType(), True),
        ])
        schema_b = StructType([
            StructField("source_id_r", LongType(), True),
        ])
        df_a = spark.createDataFrame(
            [(1, "Anvil Barn", "London", "GBP", "gb", 4.0, 9.0),
             (2, "Lake House", "Austin", "USD", "us", 3.0, 8.0)],
            schema_a,
        )
        df_b = spark.createDataFrame([(1,)], schema_b)
        df_joined = (
            df_a.join(df_b, df_a["source_id"] == df_b["source_id_r"], how="left")
            .drop("source_id_r")
        )
        assert df_joined.count() == 2

    # Data quality flag

    def test_data_quality_flag(self, spark):
        """Valid row --> GOOD; any bad condition --> NEEDS_REVIEW."""
        schema = StructType([
            StructField("property_name", StringType(), True),
            StructField("country_code",  StringType(), True),
            StructField("review_score",  DoubleType(), True),
            StructField("star_rating",   DoubleType(), True),
        ])
        df = spark.createDataFrame([
            ("Anvil Barn", "GB",  9.0, 4.0),   # GOOD
            (None,         "GB",  9.0, 4.0),   # null name      --> NEEDS_REVIEW
            ("Anvil Barn", "GBR", 9.0, 4.0),   # 3-char country --> GOOD (flag doesn't check length)
            ("Anvil Barn", "GB",  0.0, 0.0),   # zero scores    --> NEEDS_REVIEW
        ], schema)
        flags = [r["data_quality_flag"] for r in add_data_quality_flag(df).collect()]
        assert flags == ["GOOD", "NEEDS_REVIEW", "GOOD", "NEEDS_REVIEW"]

    # Final columns

    def test_final_output(self, spark):
        """Final select produces exactly 10 columns with correct names."""
        df = self.make_joined_df(spark, [(1, "Anvil Barn", "London", "GBP", "gb", 4.0, 9.0)])
        df_out = enrich_columns(df).select(*self.REQUIRED_COLS)
        assert len(df_out.columns) == 10
        assert set(df_out.columns) == set(self.REQUIRED_COLS)