1. Create a docker file with the following services - 
- zookeeper
- kafka broker
- ostgres
- grafana
 `docker compose up -d` bring up all the services

2.  Create the topic air_quality_raw

Run the following to create a topic
` docker exec -it <kafka container name> bash -lc "kafka-topics --create --topic air_quality_raw --bootstrap-server kafka:9092 --partitions 3 --replication-factor 1" `


3. Veriffy if the topic is actually created
`docker exec -it realtime-airquality-pipeline-kafka-1 bash -lc "kafka-topics --describe --topic air_quality_raw --bootstrap-server kafka:9092"`
You should see something like below - 
>>
Topic: air_quality_raw  TopicId: pfmHA5KCQ0OsdcKf3DYjNA PartitionCount: 3       ReplicationFactor: 1    Configs: 
        Topic: air_quality_raw  Partition: 0    Leader: 1       Replicas: 1     Isr: 1
        Topic: air_quality_raw  Partition: 1    Leader: 1       Replicas: 1     Isr: 1
        Topic: air_quality_raw  Partition: 2    Leader: 1       Replicas: 1     Isr: 1


4. Get you API key from the WAQI website and save it in a .env file 

5. Confirm that producer is actually producing logs 
`docker compose logs --tail 50 producer`

To go into kafka CLI - 
`docker exec -it realtime-airquality-pipeline-kafka-1 bash`

List all topics - 
`kafka-topics --bootstrap-server kafka:9092 --list`

Describe a topic  -
`kafka-topics --bootstrap-server kafka:9092 --describe --topic <topic name>`



