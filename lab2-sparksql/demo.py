#!/usr/bin/env python3

from pyspark import SparkContext
from pyspark.sql import SQLContext, Row
from pyspark.sql import functions as F

sc = SparkContext(appName = "exercise 1")
sqlContext = SQLContext(sc)

# This path is to the file on hdfs
temperature_file = sc.textFile("BDA/input/temperature-readings.csv")
lines_temperature = temperature_file.map(lambda line: line.split(";"))

# Map the lines to a Row object
temp_readings = lines_temperature.map(lambda x: Row(
    station_number=int(x[0]), 
    year=x[1].split("-")[0],
    month=x[1].split("-")[1],
    day=x[1].split("-")[2],
    time=x[2],
    temperature=float(x[3]),
    quality=x[4]))
# Create a DataFrame from the RDD
schema_temp_readings = sqlContext.createDataFrame(temp_readings)
# Register the DataFrame as a temporary table
schema_temp_readings.registerTempTable("temp_readings")


precipitation_file = sc.textFile("BDA/input/precipitation-readings.csv")
lines_precipitation = precipitation_file.map(lambda line: line.split(";"))

prec_readings = lines_precipitation.map(lambda x: Row(
    station_number=int(x[0]),
    year=x[1].split("-")[0],
    month=x[1].split("-")[1],
    day=x[1].split("-")[2],
    time=x[2],
    precipitation=float(x[3]),
    quality=x[4]))
schema_prec_readings = sqlContext.createDataFrame(prec_readings)
schema_prec_readings.registerTempTable("prec_readings")

stations_ost_file = sc.textFile("BDA/input/stations-Ostergotland.csv")
lines_stations_ost = stations_ost_file.map(lambda line: line.split(";"))

stations_ost = lines_stations_ost.map(lambda x: Row(
    station_number=int(x[0]),
    name=x[1],
    measurement_height=float(x[2]),
    latitude=float(x[3]),
    longitude=float(x[4]),
    readings_from_year=x[5].split("-")[0],
    readings_from_month=x[5].split("-")[1],
    readings_to_year=x[6].split("-")[0],
    readings_to_month=x[6].split("-")[1],
    elevation=float(x[7]),
))
schema_stations_ost = sqlContext.createDataFrame(stations_ost)
schema_stations_ost.registerTempTable("stations_ost")


def ass_1():

    # From DataFrame tempreading -> Row(year, temp) with filter for choosen years
    year_temp = schema_temp_readings.select("year", "station_number", "temperature").filter("year >= 1950 AND year <= 2014")

    #Creates 2 DataFrames 1 for maximum temp and 1 for minimum temp
    temp_max = year_temp.groupBy("year").agg(
        F.max_by("station_number", "temperature").alias("max_station_number"),
        F.max("temperature").alias("max_temp")).orderBy(F.desc("max_temp"))

    temp_min = year_temp.groupBy("year").agg(
        F.min_by("station_number", "temperature").alias("min_station_number"),
        F.min("temperature").alias("min_temp")).orderBy(F.desc("min_temp"))



    #Return DataFrame to rdd
    temp_max = temp_max.rdd
    temp_min = temp_min.rdd
    temp_max.saveAsTextFile("BDA/output_ass1_max")
    temp_min.saveAsTextFile("BDA/output_ass1_min")

ass_1()

def ass_2():
    # From DataFrame tempreading -> Row(year, month, station_number, temp) with filter for choosen years and minimum temp
    year_month_temp = schema_temp_readings.select(
        "year", "month", "station_number", "temperature").filter(
            "year >= 1950 AND year <= 2014 AND temperature > 10")
    
    #GroupsBy year and month counts each measured temp for that specific year and month
    year_month_temp_count = year_month_temp.groupBy(["year", "month"]).count().orderBy(F.desc("count"))

    #GroupsBy year and month counts how many distinct stations for that specific year and month
    year_month_temp_distCount = year_month_temp.groupBy(
        ["year", "month"]).agg(
            F.countDistinct("station_number").alias("countDistinct")).orderBy(
                F.desc("countDistinct"))
    
    year_month_temp_count = year_month_temp_count.rdd
    year_month_temp_distCount = year_month_temp_distCount.rdd

    year_month_temp_count.saveAsTextFile("BDA/output_ass2_count")
    year_month_temp_distCount.saveAsTextFile("BDA/output_ass2_distCount")


ass_2()


def ass_3():
    # Select and filter on the years
    year_month_day_temp = schema_temp_readings.select(
        "year", "month", "day", "station_number", "temperature").filter(
            "year >= 1960 AND year <= 2014"
        )
    
    # Groups by y-m-d and station, computes the daily average. Will result in columns:
    # (year, month, day, station_number, max_temp, min_temp, daily_avg)
    year_month_day_temp = year_month_day_temp.groupBy(
        [ "year", "month", "day", "station_number"]).agg(
            F.max("temperature").alias("max_temp"),
            F.min("temperature").alias("min_temp")
        ).withColumn(
            "daily_avg", (F.col("max_temp") + F.col("min_temp"))/2)

    # Computes monthly avg from the daily averages
    year_month_station_temp = year_month_day_temp.groupBy(
         [ "year", "month", "station_number"]).agg(
            F.round(F.avg("daily_avg"), 2).alias("monthly_avg")).orderBy(
            F.desc("monthly_avg")
         )

    year_month_station_temp = year_month_station_temp.rdd
    year_month_station_temp.saveAsTextFile("BDA/output_ass3")


ass_3()


def ass_4():
    year_month_day_prec = schema_prec_readings.select(
        "year", "month", "day", "station_number", "precipitation")
    station_temp = schema_temp_readings.select(
        "station_number", "temperature")

    # calculates daily precipitation of each station, and selects the max for a given y-m-d. Only keeps the ones between 100-200mm
    year_month_day_prec = year_month_day_prec.groupBy(["year", "month", "day", "station_number"]).agg(F.sum("precipitation").alias("daily_prec"))
    station_prec = year_month_day_prec.groupBy(["station_number"]).agg(F.max("daily_prec").alias("max_daily_prec"))
    station_prec = station_prec.filter("max_daily_prec >= 100 AND max_daily_prec <=200")


    # find each stations max temperature and only keeps the ones between 25-30 degrees
    station_temp = station_temp.groupBy(
        "station_number").agg(F.max("temperature").alias("max_temp"))
    station_temp = station_temp.filter("max_temp >= 25 AND max_temp <= 30")

    # joins the two DataFrames on station_number
    station_prec_temp = station_temp.join(station_prec, "station_number").orderBy(F.desc("station_number"))

    station_prec_temp = station_prec_temp.rdd
    station_prec_temp.saveAsTextFile("BDA/output_ass4")
    

ass_4()


def ass_5():
    s_y_m_prec = schema_prec_readings.select(
        "station_number", "year", "month", "precipitation").filter(
            "year >= 1993 AND year <= 2016"
        )
    
    # only keeps the precipitation readings where the stations are in Ostergotland
    s_y_m_prec = s_y_m_prec.join(
        F.broadcast(schema_stations_ost.select("station_number")),
        on="station_number",
        how="inner"
    )

    # calculates monthly precipitation for each station for a given year-month
    s_y_m_prec = s_y_m_prec.groupBy(
        ["station_number", "year", "month"]).agg(F.sum("precipitation").alias("monthly_prec"))
    
    # calculates the average monthly precepitation in Ostergotland for a given year-month
    y_m_prec = s_y_m_prec.groupBy(
        ["year", "month"]).agg(F.avg("monthly_prec").alias("avg_monthly_prec")).orderBy(F.desc("year"), F.desc("month"))

    y_m_prec = y_m_prec.rdd
    y_m_prec.saveAsTextFile("BDA/output_ass5")

ass_5()
