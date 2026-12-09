# Real-Time IoT Ingestion Pipeline with Schema Drift Handling

Beginner-friendly local project using Python, Apache Kafka, Docker Compose and PostgreSQL.

## 1. Prerequisites

Install:
- Python 3.10 or newer
- Docker Desktop
- Visual Studio Code (recommended)

Start Docker Desktop before continuing.

## 2. Start Kafka and PostgreSQL

Open a terminal in this project folder and run:

```bash
docker compose up -d
```

Check that both containers are running:

```bash
docker compose ps
```

The services use:
- Kafka: `localhost:9092`
- PostgreSQL: `localhost:5432`
- Database: `iot_warehouse`
- Username: `iot_user`
- Password: `iot_password`

## 3. Create a Python virtual environment

Windows PowerShell:

```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
```

If PowerShell blocks activation, use:

```powershell
.\venv\Scripts\activate.bat
```

macOS/Linux:

```bash
python3 -m venv venv
source venv/bin/activate
```

## 4. Install Python packages

```bash
python -m pip install --upgrade pip
pip install -r requirements.txt
```

## 5. Run the consumer first

Open Terminal 1:

```bash
python consumer.py
```

The consumer creates the PostgreSQL tables automatically.

## 6. Run the IoT producer

Open Terminal 2 in the same project folder, activate the virtual environment, then run:

```bash
python producer.py
```

The producer sends a new sensor event approximately every two seconds.

You should see:
- `SENT` messages in the producer terminal.
- `VALID event` messages in the consumer terminal.
- `SCHEMA DRIFT DETECTED` warnings when new fields appear.
- Batch save messages after records are written to PostgreSQL.

## 7. View the database results

You can use pgAdmin or the PostgreSQL command line.

To open psql inside the Docker container:

```bash
docker exec -it iot-postgres psql -U iot_user -d iot_warehouse
```

Then run:

```sql
SELECT * FROM sensor_records ORDER BY ingested_at DESC LIMIT 10;
SELECT * FROM schema_changes;
SELECT * FROM dead_letter;
```

You can also open `queries.sql` for more analytics queries.

## 8. Test data quality handling

To test invalid data, temporarily add this line in `create_event()` in `producer.py`:

```python
event["humidity"] = 150
```

The consumer should reject the event and write it to `dead_letter`, rather than stopping the pipeline.

Remove the test line after the demonstration.

## 9. Stop the project

Stop the producer and consumer using Ctrl+C.

Stop Docker services:

```bash
docker compose down
```

To also delete stored PostgreSQL data and Kafka container data, use:

```bash
docker compose down -v
```

Warning: `-v` deletes the database volume.

## 10. Project design notes

- Schema versions 1 and 2 are explicitly described in `consumer.py`.
- Unknown fields are detected and preserved in the `extra_fields` JSONB column.
- Schema changes are tracked in `schema_changes`.
- Invalid events are saved in `dead_letter`.
- The consumer writes micro-batches to PostgreSQL.
- Kafka offsets are committed only after a successful database transaction.
- Event IDs and `ON CONFLICT DO NOTHING` make repeated delivery safe for the main event table.

This is a single-machine learning/demo setup. A production deployment should add authentication, TLS, a managed schema registry, stronger monitoring/alerting, retention policies, and multi-broker fault tolerance.
