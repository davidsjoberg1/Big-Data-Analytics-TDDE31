from __future__ import division
from math import radians, cos, sin, asin, sqrt, exp
from datetime import datetime
from pyspark import SparkContext

sc = SparkContext(appName="lab_kernel")


def date_of_year(date):
    """ 
    Converts a date-string in the format Y-m-d to a day of the year between 1-366
    """
    return datetime.strptime(date, "%Y-%m-%d").timetuple().tm_yday   


h_distance = 250 
h_date = 15
h_time = 3

# Coordintates for prediction
a = 58.3971 
b = 15.5783 

chosen_date = "2024-06-06"
chosen_date_formated = datetime.strptime(chosen_date, "%Y-%m-%d")
chosen_date_int = date_of_year(chosen_date)

# Multiplication/addition to calculate the kernel
SUM = True 

# This path is to the file on hdfs
temperature_file = sc.textFile("BDA/input/temperature-readings.csv")
lines_temperature = temperature_file.map(lambda line: line.split(";"))

# TODO: ta bort denna rad vid slutinlämning
#lines_temperature = lines_temperature.sample(False, 0.1)  # Sample 10% of the data


# (key, value) = ((station_number, date, num_of_day, time), temperature)
temperature_readings = lines_temperature.map(lambda x: (
    (int(x[0]),  # station_number
    datetime.strptime(x[1], "%Y-%m-%d"), # date y-m-d
    date_of_year(x[1]), # 1-366
    datetime.strptime(x[2], f"%H:%M:%S")),  # time as dateteime object
    float(x[3]),  # temperature
))
temperature_readings = temperature_readings.cache()


stations_file = sc.textFile("BDA/input/stations.csv")
lines_stations = stations_file.map(lambda line: line.split(";"))

# (key, value) = (station_number, (latitude, longitude))
stations = lines_stations.map(lambda x: (
    int(x[0]), # station_number
    (float(x[3]), # latitude
    float(x[4])) # longitude
))
stations = stations.collectAsMap()
bc_stations = sc.broadcast(stations)

# Times to do the temperature prediction on. Will be formated into datetime objects and broadcasted to the nodes
times = ["00:00:00", "22:00:00", "20:00:00", "18:00:00",
         "16:00:00", "14:00:00", "12:00:00", "10:00:00",
         "08:00:00", "06:00:00", "04:00:00"]
formated_times = []
for time in times:
    formated_times.append(datetime.combine(chosen_date_formated, datetime.strptime(time, "%H:%M:%S").time()))
bc_times = sc.broadcast(formated_times)



def haversine(lon1, lat1, lon2, lat2):
    """
    Calculate the great circle distance between two points
    on the earth (specified in decimal degrees)
    """
    # convert decimal degrees to radians
    lon1, lat1, lon2, lat2 = map(radians, [lon1, lat1, lon2, lat2])
    # haversine formula
    dlon = lon2 - lon1
    dlat = lat2 - lat1
    a = sin(dlat/2)**2 + cos(lat1) * cos(lat2) * sin(dlon/2)**2
    c = 2 * asin(sqrt(a))
    km = 6367 * c
    return km


def date_distance(date1, date2):
    """
    Calculate the distance in days between two dates
    """
    days_diff = abs(date1 - date2)
    return min(days_diff, 366-days_diff)



def time_distance(time1, time2):
    """
    Calculates the distance in hours between two datetime.time objects
    """
    t1 = time1.hour*3600 + time1.minute*60 + time1.second
    t2 = time2.hour*3600 + time2.minute*60 + time2.second
    diff_hours = abs(t2 - t1) / 3600

    # Get shortest distance around the clock
    return min(diff_hours, 24 - diff_hours)


def gaussian(u):
    """
    Gaussian kernel function
    """
    return exp(-u**2)



def predict_temp(reading):
    """
    
    """

    # Extract the values from a reading
    station_number = reading[0][0]
    date_reading = reading[0][1]
    day_reading = reading[0][2]
    time_reading = reading[0][3]
    temp = reading[1]

    # Extract the latitude and longitude from the readings station
    lat, lon = bc_stations.value[station_number]


    # List that will contain ((time), (weighted_temp, kernel))
    out = []

    # If the date for the reading is after our chosen date we will not use it in our prediction
    if date_reading > chosen_date_formated:
        return out


    kernel_distance = gaussian(haversine(lon, lat, b, a)/h_distance)
    kernel_date = gaussian(date_distance(day_reading, chosen_date_int)/h_date)

    

    for time in bc_times.value:
        # If same date but time is at/after the time we want to predict ==> do not use that reading
        if date_reading == chosen_date_formated and time_reading.time() >= time.time():
            continue
        
        kernel_time = gaussian(time_distance(time_reading.time(), time.time())/h_time)

        # Mulitplication or addition to calculate the kernel
        if SUM == True:
            kernel = kernel_distance + kernel_date + kernel_time
        else:
            kernel = kernel_distance * kernel_date * kernel_time
        weighted_temp = kernel * temp
        
        out.append((time, (weighted_temp, kernel)))
    return out



predictions = (
    temperature_readings
      .flatMap(predict_temp)                         # (time, (weighted_temp, kernel))
      .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])) # sum values to get numerator and deniminator
      .mapValues(lambda nd: nd[0] / nd[1])            # divide on executors
      .collect() 
)


for prediction in sorted(predictions):
    print(f'Time: {prediction[0].time()}, Temperature: {prediction[1]}')



    




    

    




