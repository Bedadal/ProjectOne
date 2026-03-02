import sys
import os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

# External config
from config.db_config import POSTGRES_URL, POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_DRIVER

# Package imports
from .spark_session import get_spark_session
from .extractor import AppleDataExtractor
from .transform import (
    AirpodsAfterIphoneTransformer,
    OnlyAirpodsAndIphoneTransformer,
    TopSellingProductsTransformer
)
from .loader import PostgresLoader

spark = get_spark_session()

class FirstWorkFlow:
    def run(self):
        dfs = AppleDataExtractor(spark).extract()
        transformer = AirpodsAfterIphoneTransformer()
        resultDF = transformer.transform(dfs)
        resultDF.show()
        print(resultDF.count())
        PostgresLoader(resultDF, "airpods_after_iphone").sink()


class SecondWorkFlow:
    def run(self):
        dfs = AppleDataExtractor(spark).extract()
        df = OnlyAirpodsAndIphoneTransformer().transform(dfs)
        PostgresLoader(df, "only_airpods_iphone").sink()

class ThirdWorkFlow:
    def run(self):
        dfs = AppleDataExtractor(spark).extract()
        df = TopSellingProductsTransformer().transform(dfs)
        PostgresLoader(df, "top_selling_products").sink()

if __name__ == "__main__":
    workflow = "first"  # first | second | third

    if workflow == "first":
        FirstWorkFlow().run()
    elif workflow == "second":
        SecondWorkFlow().run()
    else:
        ThirdWorkFlow().run()
print("sucess")

