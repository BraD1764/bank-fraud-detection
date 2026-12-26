Write-Host "Starting Kafka + Postgres..."
docker compose up -d
Start-Sleep -Seconds 5

Write-Host "Starting Spark streaming job..."
Start-Process powershell -ArgumentList "-NoExit", "-Command", "docker run --rm --network host -v `"$PWD:/app`" -w /app apache/spark:4.1.0 /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0 /app/spark/streaming_job.py"

Start-Sleep -Seconds 15

Write-Host "Starting transaction producer..."
Start-Process powershell -ArgumentList "-NoExit", "-Command", "python producer/transaction_producer.py"

Write-Host "Pipeline running. Close the two new windows to stop."