from dabs_demo.CurrencyDataSourceReader import CurrencyDataSourceReader
from pyspark.sql.datasource import DataSource
from pyspark.sql.types import StructType


class NBPDataSource(DataSource):
    @classmethod
    def name(cls):
        return "currency"

    def schema(self):
        return "currency string, date string, rate string"

    def reader(self, schema: StructType):
        return CurrencyDataSourceReader(schema, self.options)
