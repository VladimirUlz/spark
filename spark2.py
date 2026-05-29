from pyspark.sql import SparkSession
spark = SparkSession.builder.appName('Spark DF exam').master('yarn').getOrCreate()

import pyspark.sql.functions as f
from pyspark.sql.types import *
from pyspark.sql import Window

# Функция для подсчета доли положительных слов
def calculate_positive_words(words):
    if words is None:
        return 0
    pos_count = sum(1 for word in words if word in positive_words_set)
    return pos_count
# Функция для подсчета доли негативных слов
def calculate_negative_words(words):
    if words is None:
        return 0
    neg_count = sum(1 for word in words if word in negative_words_set)
    return neg_count
# Функция для подсчета P/(P+N)
def calculate_positive_ratio(positive_words, negative_words):
    if positive_words + negative_words == 0:
        return 0.5
    else:
        return positive_words / (positive_words + negative_words)
# Регистрация UDF
positive_words_udf = f.udf(calculate_positive_words, IntegerType())
negative_words_udf = f.udf(calculate_negative_words, IntegerType())
positive_ratio_udf = f.udf(calculate_positive_ratio, FloatType())

# Подключение файла review_sample
df_reviews = (
    spark.read.format("json") 
    .load("/data/yelp/review_sample") 
)
# Предобработка текста: приводим к нижнему регистру и удаляем знаки препинания
df_reviews = df_reviews.withColumn(
    "cleaned_text",
    f.lower(f.col("text")
    ))
# Преобразование поля 'cleaned_text' в массив
df_reviews_array = df_reviews.withColumn(
    "cleaned_text", f.split(df_reviews["cleaned_text"], " ")
    )

# Загрузка данных и преобразование в set
positive_words_set = set(spark.read.text("/datasets/positive_words.txt").rdd.flatMap(lambda x: x).collect())
negative_words_set = set(spark.read.text("/datasets/negative_words.txt").rdd.flatMap(lambda x: x).collect())

# Применяем UDF к DataFrame
reviews_with_counts = df_reviews_array.withColumn(
    "positive_words", positive_words_udf(f.col("cleaned_text"))
).withColumn(
    "negative_words", negative_words_udf(f.col("cleaned_text"))
).withColumn(
    "positive_ratio", positive_ratio_udf(f.col("positive_words"), f.col("negative_words"))
)


# Вычисляем корреляцию между вектором D и количеством звезд
correlation = reviews_with_counts.stat.corr("positive_ratio", "stars")
# Выводим результат
print(correlation)
