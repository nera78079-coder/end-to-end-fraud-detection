# NB

#### Type CASH_OUT or DEBIT or CASH-IN or PAYMENT or TRANSFER

#### RIB (sender)or nameOrig: Name of the source account starts with C and is followed by 10 numbers.

#### RIB (revciver) or nameDest: Name of the source account starts with C or M and is followed by 10 numbers.

#### IsFlaggedFraud should be 0 or 1 mean not fraud or fraud

#### Step is number represent hour in 12 format 

# Using Docker Compose

## Build Image

```bash
cd data-sience/end-end-fraud-detection

docker compose build
```

## start Services

```bash
cd data-sience/end-end-fraud-detection

docker compose up -d
```

## Usefull Command

```bash 
docker compose down # shutdown all services 

docker compose ps # display all active services

docker compose ps -a # display all no active services

docker compose logs service name

docker system prune -a --volumes # remove all Docker containers and images

docker rmi image name # delete image

docker rm container name # delete container image

docker images # display images

docker compose logs --tail=100  service name
```

## Services Names

- backend
- spark
- db
- kafka
- frontend

## kafka  

####  list all topics

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --list \
  --bootstrap-server localhost:9092
```


####  list all message for specific topic

```bash 
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --topic transaction-credential \
  --bootstrap-server localhost:9092 \
  --from-beginning
 ```
### PostgreSQl databases  


```bash 
docker exec -it fraud_db  psql -U fraudDetectionDev -d fraudDetection
```


```bash 
\l # list all users and databases 

\d database name # list on relations

select * from fraudDetection;
```
