The main idea of this application is listening a directory, get the data inputted, process and send to stream. This app was developed using _Spark Streaming_.

**HOW IT WORKS** 

The application is listening all the time the directory /home/dgomes/inputs through the command `val streamingDataFrame = spark.readStream.schema(csvSchema).csv("/home/dgomes/inputs/")` **(LINE 30)**, we could replace it to read a file system as AWS S3, GCP Cloud Storage or a Kafka producer. When a new file is written in /home/dgomes/inputs the application reads this file, get its content, verify what is the closest airport based on a list of airports and send this information to stream, in this application the output goes to a console, but we can replace it easily to send to Kafka using

`df3.filter("uuid is not null").selectExpr("CAST(uuid AS STRING) AS key", "to_json(struct(*)) AS value").writeStream`
      `.format("kafka")`
      `.outputMode("complete")`
      `.option("truncate", "false")`
      `.option("topic", "topicName")`
      `.option("kafka.bootstrap.servers", "host:port")`
      `.option("checkpointLocation", "location/path")`
      `.start()`
      `.awaitTermination()`

The input file format need to be like the sample_data file provided by TravelAudience GitHub. Here is a example

`uuid,geoip_latitude,geoip_longitude` **(header)**

`DDEFEBEA-98ED-49EB-A4E7-9D7BFDB7AA0B,-37.83330154418945,145.0500030517578` **(line)**

**OBSERVATIONS**

The dfairport is read from file, but in production mode, the best approach would be create a table and cache its content in memory to query it just once.

The code below provide us the closest airport. The logic behind this big code is:
- Calculate the distance in miles from point A to point B and concat with iata_code
- Get the min to extract the shorter distance that will be concatenated with its iata_code
- Final step is substring to remove the distance and let just the iata_code of the closest airport

`substr(min(6371*ACOS(COS(RADIANS(90-ul.geoip_latitude))*COS(RADIANS(90-ai.latitude))+SIN(RADIANS(90-ul.geoip_latitude))*SIN(RADIANS(90-ai.latitude))*COS(RADIANS(ul.geoip_longitude-ai.longitude)))/1.609 || "_" || ai.iata_code),position("_",min(6371*ACOS(COS(RADIANS(90-ul.geoip_latitude))*COS(RADIANS(90-ai.latitude))+SIN(RADIANS(90-ul.geoip_latitude))*SIN(RADIANS(90-ai.latitude))*COS(RADIANS(ul.geoip_longitude-ai.longitude)))/1.609 || "_" || ai.iata_code))+1,length(min(6371*ACOS(COS(RADIANS(90-ul.geoip_latitude))*COS(RADIANS(90-ai.latitude))+SIN(RADIANS(90-ul.geoip_latitude))*SIN(RADIANS(90-ai.latitude))*COS(RADIANS(ul.geoip_longitude-ai.longitude)))/1.609 || "_" || ai.iata_code))) as iata_code`

When reading from file each row in a file will be treated as a single message as well when you write the stream with multiple inputs.