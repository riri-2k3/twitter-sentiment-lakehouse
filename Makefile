.PHONY: run-ui install data hdfs-up hdfs-down hdfs-ingest run run-hdfs test lint publish clean

PY ?= python3
DAYS ?= 3
TPH ?= 400

install:            ## install python deps
	$(PY) -m pip install -r requirements-dev.txt

data:               ## generate synthetic raw tweet logs into data/raw/tweets
	$(PY) scripts/generate_tweets.py --out data/raw/tweets --days $(DAYS) --tweets-per-hour $(TPH)

hdfs-up:            ## start single-node Hadoop in Docker (UI: http://localhost:9870)
	docker compose -f infra/hadoop/docker-compose.yml up -d

hdfs-down:
	docker compose -f infra/hadoop/docker-compose.yml down

hdfs-ingest:        ## copy data/raw/tweets into HDFS /landing/twitter/raw
	bash scripts/hdfs_ingest.sh

run:                ## run bronze->silver->gold locally from local disk
	$(PY) jobs/run_pipeline.py --stage all

run-ui:             ## same as run, but keeps the Spark UI (localhost:4040) open until you press Enter
	$(PY) jobs/run_pipeline.py --stage all --pause

run-hdfs:           ## run the pipeline reading raw logs from HDFS
	$(PY) jobs/run_pipeline.py --stage all --raw hdfs://localhost:8020/landing/twitter/raw

publish:            ## push gold tables to BigQuery (set GCP_PROJECT)
	$(PY) jobs/run_pipeline.py --stage publish --bq-project $(GCP_PROJECT)

test:
	$(PY) -m pytest -q

lint:
	ruff check src jobs scripts tests

clean:
	rm -rf data/lake data/export_staging spark-warehouse metastore_db
