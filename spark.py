from pyspark.sql import SparkSession
spark = SparkSession.builder.appName('Spark DF practice').master('yarn').getOrCreate()

import pyspark.sql.functions as f
from pyspark.sql.types import *
from pyspark.sql import Window
import sys


# Чтение и предобработка файла checkin
schema_checkin = StructType(fields=[
    StructField("business_id", StringType()),
    StructField("date", StringType()),
])
# Подключение файла
df_checkin = (spark.read.format("json")
    .load("/data/yelp/checkin", header=True, schema=schema_checkin)
)
# Преобразование поля 'date' в массив
df_checkin_array = df_checkin.withColumn("date", f.split(df_checkin["date"], ", "))
# Применение explode для преобразования массива в строки
df_exploded = df_checkin_array.select(
    'business_id', 
    f.explode('date').alias('mnth')
)
# Преобразование строки даты в формат yyyy-mm
df_formated = df_exploded.withColumn(
    "mnth", 
    f.date_format(f.to_date(df_exploded["mnth"], "yyyy-MM-dd HH:mm:ss"), "yyyy-MM")
)


# Подключение файла business
df_business = (spark.read.format("json")
    .load("/data/yelp/business")
)
# Фильтрация по определенным столицам
df_business_filtered = df_business.select('business_id', 'categories')
# Преобразование поля 'categories' в массив
df_business_array = df_business_filtered.withColumn("categories", f.split(df_business_filtered["categories"], ", "))
# Применение explode для преобразования массива в строки
df_business_exploded = df_business_array.select(
    'business_id', 
    f.explode('categories').alias('category')
)


# Join двух преобработанных таблиц
df_checkins_joined = df_formated.join(df_business_exploded, how='inner', on='business_id')
# Аггрегация и сортировка данных
df_aggregated = df_checkins_joined.groupby(
    ['mnth', 'category']
).agg(
    f.count('business_id').alias('checkins')
).orderBy(f.col('mnth'), f.col('category'))


# Получение выходной папки из аргумента командной строки
output_folder = sys.argv[1]
# Сохранение DataFrame в CSV
df_aggregated.write.csv(output_folder, header=False, sep='\t')
