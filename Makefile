# ── sei-accounting-demo Makefile ─────────────────────────────────────────────
# Works inside the ODH VSCode workbench terminal
# All targets assume you are in the repo root

PYTHON   ?= python3
PIP      ?= pip3
VENV     ?= .venv
AIRFLOW  ?= airflow
DBT      ?= dbt
PORT     ?= 5001

.PHONY: help install api airflow-init airflow-up demo demo-file demo-errors \
        dbt-run dbt-test lint test clean

help:
	@echo ""
	@echo "  SEI Accounting Demo — available targets"
	@echo "  ─────────────────────────────────────────────────────"
	@echo "  make install        Install Python deps (flask, requests)"
	@echo "  make api            Start mock SEI API on :$(PORT)"
	@echo "  make airflow-init   Create Airflow DB + admin user"
	@echo "  make airflow-up     Start Airflow scheduler + webserver"
	@echo "  make demo           Run interactive API error scenario demo"
	@echo "  make demo-file      Run interactive file scenarios demo"
	@echo "  make demo-errors    Run all error curl commands automatically"
	@echo "  make deploy-dags    Copy DAGs into AIRFLOW_HOME/dags"
	@echo "  make dbt-run        Run full dbt medallion (bronze→silver→gold)"
	@echo "  make dbt-test       Run dbt tests"
	@echo "  make lint           Run ruff + black check"
	@echo "  make test           Run pytest"
	@echo "  make clean          Remove __pycache__, logs, file_drop"
	@echo ""

# ── Setup ─────────────────────────────────────────────────────────────────────

install:
	$(PIP) install flask requests --quiet

install-dev:
	$(PIP) install flask requests pytest pytest-mock ruff black --quiet

# ── Mock API ──────────────────────────────────────────────────────────────────

api:
	@echo "Starting mock SEI API on :$(PORT)..."
	@MOCK_SEI_API_PORT=$(PORT) $(PYTHON) mock_sei_api/app.py

api-bg:
	@echo "Starting mock SEI API in background..."
	@MOCK_SEI_API_PORT=$(PORT) $(PYTHON) mock_sei_api/app.py > /tmp/sei_api.log 2>&1 &
	@sleep 2
	@curl -sf http://localhost:$(PORT)/health && echo "API is UP" || echo "API failed — check /tmp/sei_api.log"

api-stop:
	@pkill -f "mock_sei_api/app.py" 2>/dev/null && echo "API stopped" || echo "Not running"

api-health:
	@curl -sf http://localhost:$(PORT)/health | python3 -m json.tool

# ── Airflow ───────────────────────────────────────────────────────────────────

airflow-init:
	@echo "Initialising Airflow DB..."
	$(AIRFLOW) db migrate
	$(AIRFLOW) users create \
		--username admin --password admin \
		--firstname BBH --lastname Demo \
		--role Admin --email admin@bbh.demo || true
	@echo "Done — login: admin / admin"

airflow-up:
	@echo "Starting Airflow scheduler + webserver..."
	$(AIRFLOW) scheduler &
	$(AIRFLOW) webserver --port 8080

deploy-dags:
	@DAGS=$${AIRFLOW__CORE__DAGS_FOLDER:-$${AIRFLOW_HOME:-/opt/airflow}/dags}; \
	echo "Deploying to $$DAGS"; \
	mkdir -p $$DAGS/sei_accounting_demo/sei_client; \
	cp dags/sei_accounting_transform.py           $$DAGS/; \
	cp dags/sei_file_ingestion_with_backfill.py   $$DAGS/; \
	cp sei_client/client.py                       $$DAGS/sei_accounting_demo/sei_client/; \
	touch $$DAGS/sei_accounting_demo/__init__.py; \
	touch $$DAGS/sei_accounting_demo/sei_client/__init__.py; \
	echo "Done"

trigger-dag1:
	$(AIRFLOW) dags trigger sei_accounting_transform

trigger-dag2:
	$(AIRFLOW) dags trigger sei_file_ingestion_with_backfill

trigger-dag2-late:
	$(AIRFLOW) dags trigger sei_file_ingestion_with_backfill \
		--conf '{"simulate_late_file": true, "file_arrives_in_seconds": 8}'

trigger-dag2-correction:
	$(AIRFLOW) dags trigger sei_file_ingestion_with_backfill \
		--conf '{"simulate_late_file": false, "file_arrives_in_seconds": 3}'

# ── Interactive demo runners ──────────────────────────────────────────────────

demo: api-bg
	@sleep 1
	$(PYTHON) demo_runner.py
	@$(MAKE) api-stop

demo-file: api-bg
	@sleep 1
	$(PYTHON) demo_file_scenarios.py
	@$(MAKE) api-stop

demo-errors: api-bg
	@sleep 1
	@bash scripts/demo_curl_errors.sh
	@$(MAKE) api-stop

# ── dbt ───────────────────────────────────────────────────────────────────────

dbt-run:
	cd dbt_project && $(DBT) run --profiles-dir . --project-dir .

dbt-test:
	cd dbt_project && $(DBT) test --profiles-dir . --project-dir .

dbt-bronze:
	cd dbt_project && $(DBT) run --select bronze.* --profiles-dir . --project-dir .

dbt-silver:
	cd dbt_project && $(DBT) run --select silver.* --profiles-dir . --project-dir .

dbt-gold:
	cd dbt_project && $(DBT) run --select gold.* --profiles-dir . --project-dir .

# ── Dev tools ─────────────────────────────────────────────────────────────────

lint:
	ruff check . --fix
	black --check .

test:
	$(PYTHON) -m pytest tests/ -v

clean:
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null; true
	rm -rf file_drop /tmp/sei_api.log /tmp/sei_file_drop
	find . -name "*.pyc" -delete

# ── Seeds & Feeds ─────────────────────────────────────────────────────────────

generate-feeds:
	$(PYTHON) scripts/generate_feeds.py --scenario all

generate-feeds-a:
	$(PYTHON) scripts/generate_feeds.py --scenario A

generate-feeds-b:
	$(PYTHON) scripts/generate_feeds.py --scenario B

generate-feeds-c:
	$(PYTHON) scripts/generate_feeds.py --scenario C

load-seeds:
	bash scripts/load_seeds.sh

load-seeds-only:
	bash scripts/load_seeds.sh --seeds-only

load-feeds-only:
	bash scripts/load_seeds.sh --feeds-only

dbt-seed:
	cd dbt_project && $(DBT) seed --profiles-dir . --project-dir .

dbt-seed-ref:
	cd dbt_project && $(DBT) seed --select reference.* --profiles-dir . --project-dir .

dbt-seed-staging:
	cd dbt_project && $(DBT) seed --select staging.* --profiles-dir . --project-dir .

# ── Dual publish (PBDW + IMDW) ────────────────────────────────────────────────

deploy-publish-dag:
	@DAGS=$${AIRFLOW__CORE__DAGS_FOLDER:-$${AIRFLOW_HOME:-/opt/airflow}/dags}; \
	cp dags/sei_dual_publish.py $$DAGS/; \
	echo "Deployed sei_dual_publish.py → $$DAGS"

trigger-publish:
	$(AIRFLOW) dags trigger sei_dual_publish

trigger-publish-pbdw-only:
	$(AIRFLOW) dags trigger sei_dual_publish \
		--conf '{"target_pbdw": true, "target_imdw": false}'

trigger-publish-imdw-only:
	$(AIRFLOW) dags trigger sei_dual_publish \
		--conf '{"target_pbdw": false, "target_imdw": true}'

trigger-publish-full-refresh:
	$(AIRFLOW) dags trigger sei_dual_publish \
		--conf '{"full_refresh": true, "target_pbdw": true, "target_imdw": true}'

dbt-run-pbdw:
	cd dbt_project && $(DBT) run \
		--select publish.pbdw.* \
		--target pbdw \
		--profiles-dir . --project-dir .

dbt-run-imdw:
	cd dbt_project && $(DBT) run \
		--select publish.imdw.* \
		--target imdw \
		--profiles-dir . --project-dir .

dbt-test-pbdw:
	cd dbt_project && $(DBT) test \
		--select publish.pbdw.* \
		--target pbdw \
		--profiles-dir . --project-dir .

dbt-test-imdw:
	cd dbt_project && $(DBT) test \
		--select publish.imdw.* \
		--target imdw \
		--profiles-dir . --project-dir .

dbt-run-all-targets:
	@echo "Running full pipeline across all targets..."
	cd dbt_project && $(DBT) run --select bronze.* silver.* gold.* --profiles-dir . --project-dir .
	cd dbt_project && $(DBT) run --select publish.pbdw.* --target pbdw --profiles-dir . --project-dir .
	cd dbt_project && $(DBT) run --select publish.imdw.* --target imdw --profiles-dir . --project-dir .
	@echo "All targets complete."

# ── SEI folder watcher ────────────────────────────────────────────────────────

setup-sei-folder:
	bash scripts/setup_sei_folder.sh

setup-sei-folder-custom:
	bash scripts/setup_sei_folder.sh --base $(SEI_BASE)

drop-file:
	@echo "Dropping $(FILE) into incoming/"
	cp $(FILE) ${SEI_FILE_BASE:-/opt/app_root/webfs/SEI}/incoming/

drop-daily:
	cp feeds/daily/sei_daily_feed_20250515.csv \
	   ${SEI_FILE_BASE:-/opt/app_root/webfs/SEI}/incoming/
	@echo "Dropped sei_daily_feed_20250515.csv (NORMAL + LATE_ADD + AMENDED)"

drop-correction:
	cp feeds/corrections/sei_corrective_feed_20250516.csv \
	   ${SEI_FILE_BASE:-/opt/app_root/webfs/SEI}/incoming/
	@echo "Dropped sei_corrective_feed_20250516.csv (AMENDED only)"

drop-late-add:
	cp feeds/late_adds/sei_late_add_feed_20250516.csv \
	   ${SEI_FILE_BASE:-/opt/app_root/webfs/SEI}/incoming/
	@echo "Dropped sei_late_add_feed_20250516.csv (LATE_ADD only)"

watch-folder:
	@watch -n2 'echo "=== incoming ===" && ls -lh ${SEI_FILE_BASE:-/opt/app_root/webfs/SEI}/incoming/ 2>/dev/null || echo "(empty)"; echo "=== processing ===" && ls -lh ${SEI_FILE_BASE:-/opt/app_root/webfs/SEI}/processing/ 2>/dev/null || echo "(empty)"; echo "=== processed ===" && ls -lhR ${SEI_FILE_BASE:-/opt/app_root/webfs/SEI}/processed/ 2>/dev/null || echo "(empty)"'

deploy-watcher-dag:
	@DAGS=$${AIRFLOW__CORE__DAGS_FOLDER:-$${AIRFLOW_HOME:-/opt/airflow}/dags}; \
	mkdir -p $$DAGS/sensors; \
	cp dags/sei_file_watcher.py           $$DAGS/; \
	cp dags/sensors/sei_folder_sensor.py  $$DAGS/sensors/; \
	cp dags/sensors/sei_file_parser.py    $$DAGS/sensors/; \
	touch $$DAGS/sensors/__init__.py; \
	echo "Deployed sei_file_watcher DAG + sensors"
