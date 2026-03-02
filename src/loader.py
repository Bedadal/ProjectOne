from config.db_config import (
    POSTGRES_URL,
    POSTGRES_USER,
    POSTGRES_PASSWORD,
    POSTGRES_DRIVER
)

class PostgresLoader:
    def __init__(self, df, table):
        self.df = df
        self.table = table

    def sink(self):
        self.df.write \
            .format("jdbc") \
            .option("url", POSTGRES_URL) \
            .option("dbtable", self.table) \
            .option("user", POSTGRES_USER) \
            .option("password", POSTGRES_PASSWORD) \
            .option("driver", POSTGRES_DRIVER) \
            .mode("overwrite") \
            .save()
