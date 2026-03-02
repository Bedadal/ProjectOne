from .reader_factory import CSVDataSource

class Extractor:
    def extract(self):
        pass


class AppleDataExtractor(Extractor):
    def __init__(self, spark):
        self.spark = spark

    def extract(self):
        customerDF = CSVDataSource(
            self.spark, "lahari/datasets/customer_updated.csv"
        ).get_data_frame()

        productDF = CSVDataSource(
            self.spark, "lahari/datasets/product_updated.csv"
        ).get_data_frame()

        transactionDF = CSVDataSource(
            self.spark, "lahari/datasets/transaction_updated.csv"
        ).get_data_frame()

        return {
            "customerDF": customerDF,
            "productDF": productDF,
            "transactionDF": transactionDF
        }
