class DataSource:
    def __init__(self, spark, path):
        self.spark = spark
        self.path = path

    def get_data_frame(self):
        raise NotImplementedError


class CSVDataSource(DataSource):
    def get_data_frame(self):
        return (
            self.spark.read
            .option("header", "true")
            .csv(self.path)
        )
