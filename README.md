# Bank Fraud Detection Pipeline

Real-time banking fraud detection pipeline using Apache Kafka, Spark Structured Streaming, Docker, Terraform, GitHub Actions CI/CD, and Power BI.

## Architecture

Transaction Producer (Python)
│
▼
Apache Kafka (Docker) ── topic: bank_transactions
│
▼
Spark Structured Streaming (Docker, Linux)
├── Parses JSON transactions
├── Reads fraud threshold from data/rules/fraud_thresholds.csv
├── Flags transactions above threshold
└── Writes Parquet to data/output/
│
▼
Power BI Dashboard
├── Total transactions card
├── Fraud count card
├── Transactions by merchant category
└── Fraud transactions by location


## Tools Used

| Tool | Role |
|---|---|
| **Apache Kafka** | Real-time transaction stream ingestion |
| **Spark Structured Streaming** | Fraud rule scoring in real time |
| **Docker / docker-compose** | Runs Kafka, PostgreSQL, and Spark |
| **Terraform** | Infrastructure as code for Docker resources |
| **GitHub Actions** | CI/CD pipeline (syntax checks + docker compose validation) |
| **Spreadsheet / CSV** | Fraud threshold rule table (`data/rules/fraud_thresholds.csv`) |
| **Power BI** | Fraud monitoring dashboard |
| **PowerShell automation** | `run_pipeline.ps1` starts the full pipeline |

## Project Structure

bank-fraud-detection/
├── docker-compose.yml
├── requirements.txt
├── run_pipeline.ps1
├── producer/
│ └── transaction_producer.py
├── spark/
│ └── streaming_job.py
├── data/
│ ├── rules/fraud_thresholds.csv
│ └── output/ # Parquet results (gitignored)
├── terraform/
│ └── main.tf
└── .github/workflows/ci.yml


## How to Run

1. Start infrastructure:
   ```powershell
   docker compose up -d

   Create Kafka topic (first time only):

2. powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic bank_transactions --partitions 3 --replication-factor 1
Run Spark streaming job:

3. powershell
docker run --rm --network host -v "${PWD}:/app" -w /app apache/spark:4.1.0 /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0 /app/spark/streaming_job.py
In a second terminal, run the producer:

4. powershell
python producer/transaction_producer.py

5. Open bank-fraud-detection.pbix in Power BI Desktop and click Refresh.
Or simply run .\run_pipeline.ps1 to start steps 1, 3, and 4 automatically.