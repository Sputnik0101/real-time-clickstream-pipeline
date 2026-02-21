# Real-Time Clickstream Pipeline (Kafka + Spark Structured Streaming)

## Start Kafka
```bash
cd infra
docker compose up -d
```

## Produce events
```bash
pip install kafka-python
python producer/produce_events.py
```

## Run streaming job
```bash
pip install pyspark
python streaming_job/spark_streaming_job.py
```

## Diagram
`architecture/architecture_diagram.png`
