#!/usr/bin/env python3

from pyspark import SparkContext

sc = SparkContext(appName = "exercise 1")
# This path is to the file on hdfs
temperature_file = sc.textFile("BDA/input/temperature-readings.csv")
lines_temperature = temperature_file.map(lambda line: line.split(";"))

precipitation_file = sc.textFile("BDA/input/precipitation-readings.csv")
lines_precipitation = precipitation_file.map(lambda line: line.split(";"))

stations_ost_file = sc.textFile("BDA/input/stations-Ostergotland.csv")
lines_stations_ost = stations_ost_file.map(lambda line: line.split(";"))


def ass_1():
    # (key, value) = (year, (station_number, temperature))
    year_temperature = lines_temperature.map(lambda x: (x[1][0:4], (x[0],float(x[3]))))

    #filter
    year_temperature = year_temperature.filter(lambda x: int(x[0])>=1950 and int(x[0])<=2014)

    #Get max and min
    max_temperatures = year_temperature.reduceByKey(lambda a,b: (a[0], max(a[1], b[1])))
    min_temperatures = year_temperature.reduceByKey(lambda a,b: (a[0], min(a[1], b[1])))

    # (year, ((station_number, max_temp), (station_number, min_temp)))  
    max_min_temperatures = max_temperatures.join(min_temperatures)
    max_min_temperatures = max_min_temperatures.map(lambda x: (x[0], x[1][0], x[1][1]))

    max_min_temperatures = max_min_temperatures.sortBy(ascending = False, keyfunc=lambda k: k[1][1])
    #print(max_min_temperatures.collect())

    # Following code will save the result into /user/ACCOUNT_NAME/BDA/output folder
    max_min_temperatures.saveAsTextFile("BDA/output_ass1")

ass_1()

def ass_2():
    # (key, value) = ((year, month),(station number, temperature, 1))
    y_m_temperature = lines_temperature.map(lambda x: ((x[1][0:4], x[1][5:7]), (x[0],float(x[3]), 1)))

    #filter
    y_m_temperature = y_m_temperature.filter(lambda x: int(x[0][0])>=1950 and int(x[0][0])<=2014 and x[1][1] > 10)

    # Count
    y_m_count = y_m_temperature.reduceByKey(lambda a,b: (a[0], a[1], a[2]+b[2]))
    y_m_count = y_m_count.map(lambda x: (x[0][0], x[0][1], x[1][2]))
    y_m_count.saveAsTextFile("BDA/output_ass2")

    # part 2. Only 1 count per station
    # (key, value) = ((year, month, station_number), 1)
    y_m_s_count = y_m_temperature.map(lambda x: ((x[0][0], x[0][1], x[1][0]), 1))

    # Will reduce down so we will not have duplicate keys. Since we only want to count the distinct
    # readings we have a 1 in the reduce function
    y_m_s_count = y_m_s_count.reduceByKey(lambda a, b: 1)

    # (key, value) = ((year, month), 1)
    y_m_count = y_m_s_count.map(lambda x: ((x[0][0], x[0][1]), 1))

    # reduce by key to get the number of distinct stations
    y_m_count = y_m_count.reduceByKey(lambda a, b: a + b)
    y_m_count.saveAsTextFile("BDA/output_ass2_2")





ass_2()


def ass_3():
    # (key, value) = ((year, month, day, station_number), (min_temp, max_temp))
    ymsd_temperature = lines_temperature.map(lambda x: ((x[1][0:4], x[1][5:7], x[1][8:10], x[0]), (float(x[3]), float(x[3]))))

    #filter
    ymsd_temperature = ymsd_temperature.filter(lambda x: int(x[0][0])>=1960 and int(x[0][0])<=2014)

    # reduces to min and max temp for each day
    ymsd_temperature = ymsd_temperature.reduceByKey(lambda a,b: (min(a[0], b[0]), max(a[1], b[1])))

    # (key, value) = ((year, month, station_number), (avg_temp, 1))
    y_m_s_temperature = ymsd_temperature.map(lambda x: ((x[0][0], x[0][1], x[0][3]), ((x[1][0] + x[1][1])/2, 1)))

    #reduce by key, sums avg_temp and days -> ((year, month, station_number), (sum_avg_temp, sum_days))
    y_m_s_temperature = y_m_s_temperature.reduceByKey(lambda a,b: (a[0] + b[0], a[1] + b[1]))

    #Remaps to correct output (year, month, station_number, avg_temp=sum_temp/count)
    y_m_s_avgtemp = y_m_s_temperature.map(lambda x: (x[0][0], x[0][1], x[0][2], round(x[1][0]/x[1][1], 2)))
    y_m_s_avgtemp.saveAsTextFile("BDA/output_ass3")

ass_3()


def ass_4():
    # precipitation is interpreted as the amount of precipitation since the last reading
    # (key, value) = ((station_number, year_month_day), precipitation)
    s_d_prec = lines_precipitation.map(lambda x: ((x[0], x[1]), float(x[3])))

    #reduce precipitation. Sum all readings for a given day to get the daily percipitation
    s_d_prec = s_d_prec.reduceByKey(lambda a,b: a + b)

    # (key, value) = (station_number, max_precipitation)
    s_prec = s_d_prec.map(lambda x: (x[0][0], x[1]))
    s_prec = s_prec.reduceByKey(lambda a,b: max(a,b))

    # filter daily precipitation on 100-200mm
    # we do filtering last to not include stations outside the range
    s_prec = s_prec.filter(lambda x: x[1]>=100 and x[1]<=200)

    # (key, value) = (station_number, temperature)
    s_temp = lines_temperature.map(lambda x: (x[0], float(x[3])))

    # reduce to get maximum temperature
    s_temp = s_temp.reduceByKey(lambda a,b: max(a,b))

    #filter temperature on 25-30
    s_temp = s_temp.filter(lambda x: x[1]>=25 and x[1]<=30)

    # (key, value) = (station_number, (max_daily_precipitation, max_temperature))
    s_prec_temp = s_prec.join(s_temp)   

    # (station_number, max_daily_precipitation, max_temperature)
    s_prec_temp = s_prec_temp.map(lambda x: (x[0], x[1][0], x[1][1]))

    s_prec_temp.saveAsTextFile("BDA/output_ass4")

ass_4()


def ass_5():
    # Transforms the stations_ost RDD to a python list and then makes it a broadcast variable
    stations_ost = lines_stations_ost.map(lambda x: x[0]).collect()
    stations_ost = sc.broadcast(stations_ost)

    # (key, value) = ((station_number, year, month), precipitation)
    s_y_m_prec = lines_precipitation.map(lambda x: ((x[0], x[1][0:4], x[1][5:7]), float(x[3])))

    # Keeps only the readings from the stations in ostergotland and between 1993-2016
    s_y_m_prec = s_y_m_prec.filter(lambda x: x[0][0] in stations_ost.value and int(x[0][1])>=1993 and int(x[0][1])<=2016)

    #Sum total prec per station
    s_y_m_prec = s_y_m_prec.reduceByKey(lambda a,b: a + b)

    # (key, value) = ((year, month), (sum_prec, count))
    s_y_m_prec = s_y_m_prec.map(lambda x: ((x[0][1], x[0][2]) , (x[1], 1)))
    s_y_m_prec = s_y_m_prec.reduceByKey(lambda a,b: (a[0] + b[0], a[1] + b[1]))

    # (key, value) = (year, month, avg_prec)
    # Get the average by dividing by the number of stations in ostergotland
    s_y_m_prec = s_y_m_prec.map(lambda x: (x[0][0], x[0][1], x[1][0]/ x[1][1]))

    s_y_m_prec.saveAsTextFile("BDA/output_ass5")

ass_5()



