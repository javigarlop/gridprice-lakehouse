.DEFAULT_GOAL := help
-include .env

# Databricks CLI profile for the Free Edition workspace (see databricks.yml).
DATABRICKS_PROFILE ?= gridprice
export DATABRICKS_PROFILE

.PHONY: help install lint format test cov audit check pii-scan dbt-deps dbt-dev dbt-prod dbt-twin elementary-report contracts-twin contracts-dev contracts-prod fetch-prices generate upload-synthetic-dev test-entsoe test-spark test-twin test-twin-roles test-databricks twin-up twin-smoke twin-heartbeat twin-deliver twin-pipeline twin-sql twin-grants twin-sql-as twin-erasure-request twin-erasure-verify twin-erasure-audit twin-logs twin-down twin-lineage-up twin-lineage-down spike-auto-cdc spike-auto-cdc-nouc spike-view-grants probe-twin-grants probe-twin-erasure spike-datacontract spike-datacontract-dev catalogs ci-identity roles role-profile sql-as erasure-tables erasure-request erasure-audit rotate-ci-secret validate deploy-dev deploy-prod

help: ## Show available targets
	@grep -E '^[a-z-]+:.*## ' $(firstword $(MAKEFILE_LIST)) | awk -F':.*## ' '{printf "  %-15s %s\n", $$1, $$2}'

install: ## Install dependencies with uv
	uv sync

lint: ## Check code style, lint rules and types
	uv run ruff check .
	uv run ruff format --check .
	uv run mypy

format: ## Apply formatting and safe lint fixes
	uv run ruff check --fix .
	uv run ruff format .

test: ## Run unit tests
	uv run pytest

cov: ## Run unit tests with a coverage report
	uv run pytest --cov

test-entsoe: ## Run the tests that call the live ENTSO-E API (needs ENTSOE_API_KEY in .env)
	ENTSOE_API_KEY=$(ENTSOE_API_KEY) uv run pytest -m entsoe

# The twin's image has real Spark; .venv's pyspark is Databricks Connect. Read-only mounts, so
# pytest's cache is off.
test-spark: twin-up ## Run the Spark unit tests (chispa) in the twin's dagster-code image
	$(TWIN) run --rm --no-deps -w /opt/gridprice \
		-v $(CURDIR)/tests:/opt/gridprice/tests:ro -v $(CURDIR)/pyproject.toml:/opt/gridprice/pyproject.toml:ro \
		dagster-code python -m pytest -m spark -p no:cacheprovider tests/spark

test-twin: twin-up ## Run the end-to-end re-delivery test on the twin (own catalog; about 16 min)
	$(TWIN) run --rm -w /opt/gridprice \
		-v $(CURDIR)/tests:/opt/gridprice/tests:ro -v $(CURDIR)/pyproject.toml:/opt/gridprice/pyproject.toml:ro \
		dagster-code python -m pytest -m integration -p no:cacheprovider tests/twin/test_redelivery.py

test-twin-roles: twin-up twin-role-cache ## Test what each role reads on the twin, in python-role (no admin token; needs make twin-grants; about 3 min)
	engineer=$$($(TWIN_MINT) engineer@gridprice.test) && analyst=$$($(TWIN_MINT) analyst@gridprice.test) && \
	auditor=$$($(TWIN_MINT) auditor@gridprice.test) && analyst_es=$$($(TWIN_MINT) analyst_es@gridprice.test) && \
	$(TWIN) run --rm -w /opt/gridprice \
		-v $(CURDIR)/tests:/opt/gridprice/tests:ro -v $(CURDIR)/pyproject.toml:/opt/gridprice/pyproject.toml:ro \
		-e TWIN_TOKEN_ENGINEER="$$engineer" -e TWIN_TOKEN_ANALYST="$$analyst" -e TWIN_TOKEN_AUDITOR="$$auditor" \
		-e TWIN_TOKEN_ANALYST_ES="$$analyst_es" -e UC_TOKEN="$$analyst" \
		python-role python -m pytest -m integration -p no:cacheprovider tests/twin/test_roles.py

test-databricks: ## Run the tests that use Databricks Connect on serverless (profile $(DATABRICKS_PROFILE))
	uv run pytest -m databricks

fetch-prices: ## Fetch day-ahead prices into landing/ (DATE=YYYY-MM-DD, default tomorrow; SYNTHETIC=1 needs no token)
	ENTSOE_API_KEY=$(ENTSOE_API_KEY) uv run python -m gridprice.ingestion.entsoe $(if $(DATE),--date $(DATE)) $(if $(SYNTHETIC),--synthetic)

generate: ## Generate synthetic tariffs, customers, meters and readings into landing/ (DATE=, DAYS=)
	uv run python -m gridprice.ingestion.synthetic $(if $(DATE),--date $(DATE)) $(if $(DAYS),--days $(DAYS))

SYNTHETIC_DATASETS := tariffs customers meters readings

pii-scan: ## Fail on PII in landing/ that the ODCS contracts don't classify (LANDING=, ADR 0015)
	uv run python -m gridprice.governance.pii_scan --landing $(or $(LANDING),landing)


# Prod gets the same delivery from GitHub Actions (.github/workflows/generate-synthetic.yml).
upload-synthetic-dev: ## Deliver synthetic days (DATE=, DAYS=) to the dev Volume, without erased customers
	infra/databricks/deliver-synthetic.sh dev $(if $(DATE),--date $(DATE)) $(if $(DAYS),--days $(DAYS))

audit: ## Check dependencies for known vulnerabilities and the repo for secrets
	uv export --format requirements-txt --no-emit-project --no-dev -q | uvx pip-audit -r /dev/stdin --disable-pip --require-hashes
	gitleaks git --no-banner .

check: lint cov audit ## Run every quality check

TWIN := docker compose -f infra/compose/compose.yml

twin-up: ## Start the twin: Unity Catalog OSS (:8090), Postgres, Dagster UI (http://localhost:3000)
	mkdir -p .twin/warehouse .twin/landing
	$(TWIN) up -d --build --wait

twin-smoke: twin-up ## Spark writes and reads a Delta table registered in Unity Catalog OSS
	$(TWIN) run --rm --service-ports spark smoke.py

twin-heartbeat: twin-up ## Dagster materializes the twin_heartbeat asset (Spark -> Delta -> UC OSS)
	$(TWIN) exec dagster-code dagster asset materialize -m gridprice_orchestration --select twin_heartbeat

# spark-sql runs from /tmp with the in-memory catalog: otherwise it creates a Hive (Derby)
# metastore in its read-only working directory. Unity Catalog is the real catalog anyway.
twin-sql: twin-up ## Spark SQL on the twin as admin: Q="SELECT ..." runs a query, no Q opens a shell
	$(TWIN) run --rm -w /tmp --entrypoint /opt/twin/with-uc-token.sh spark \
		/opt/spark/bin/spark-sql --conf spark.sql.catalogImplementation=in-memory $(if $(Q),-e "$(Q)")

# Grants on the twin (ADR 0012): the role users and their grants, from governance/oss/grants.yml.
# pipeline_job runs this after dbt; by hand, run it after dbt-twin: the auditor's table grant
# needs marts.customers_masked to exist.
twin-grants: twin-up ## Create the twin's role users and make their grants match governance/oss/grants.yml
	$(TWIN) run --rm --no-deps -v $(CURDIR)/governance:/opt/gridprice/governance:ro \
		dagster-code python -m gridprice.governance.twin_grants /opt/gridprice/governance/oss/grants.yml

# A role's token, signed by Mint.java inside uc with the server's key; the user must exist
# (make twin-grants). Spark then reads as that role: a refused read is an HTTP 403, a refused
# write hangs in Delta's commit retries (ADR 0012), so the query gets a time limit.
TWIN_MINT := $(TWIN) exec -T uc sh -c 'java -cp "$$(cat server/target/classpath)" /opt/uc-tools/Mint.java "$$0"'

# The role sessions' network is internal (no internet; audit Leak D, ADR 0012), so their Spark
# can't download its packages. This fills their own cache once; later runs exit at once.
twin-role-cache: ## Fill the role sessions' Spark package cache (once; they run offline)
	$(TWIN) run --rm -T role-cache

twin-sql-as: twin-up twin-role-cache ## Spark SQL on the twin as a role (ROLE=analyst|engineer|auditor|analyst_es Q="SELECT ...")
	@echo "$(ROLE)" | grep -Eqx 'engineer|analyst|auditor|analyst_es' || { echo "usage: make twin-sql-as ROLE=engineer|analyst|auditor|analyst_es Q=..." >&2; exit 2; }
	@test -n "$(Q)" || { echo "usage: make twin-sql-as ROLE=$(ROLE) Q=\"SELECT ...\"" >&2; exit 2; }
	token=$$($(TWIN_MINT) $(ROLE)@gridprice.test) && \
	$(TWIN) run --rm -e UC_TOKEN="$$token" spark-role \
		timeout 180 /opt/spark/bin/spark-sql --conf spark.sql.catalogImplementation=in-memory -e "$(Q)"

# The twin's counterpart of the two GitHub workflows' uploads to the prod Volume, with the same
# layout: synthetic datasets by file name (an unchanged file is not copied again; copies get the
# delivery time as mtime, which the sensor watches), and prices
# changed since the last delivery into a new run=<UTC time>/ folder.
TWIN_RAW := .twin/landing/raw
TWIN_PRICES_MARK := .twin/landing/.prices-delivered
TWIN_ERASED := .twin/landing/control/erased_customers.txt
twin-deliver: ## Copy landing/ into the twin's landing area; Dagster's landing_sensor then loads Bronze
	@# landing/ comes from make generate, which doesn't know who the twin erased: copying it
	@# would bring them back. After an erasure, the twin's own delivery (asset landing/synthetic)
	@# leaves them out; only prices are copied from here.
	if [ -s $(TWIN_ERASED) ]; then \
		echo "synthetic datasets: not copied, the twin has erased customers ($(TWIN_ERASED)); deliver them with Dagster's landing/synthetic"; \
	else for dataset in $(SYNTHETIC_DATASETS); do \
		mkdir -p $(TWIN_RAW)/$$dataset && rsync -r --checksum landing/$$dataset/ $(TWIN_RAW)/$$dataset/ || exit 1; \
	done; fi
	run=$(TWIN_RAW)/prices/run=$$(date -u +%Y%m%dT%H%M%SZ); \
	files=$$(cd landing/prices && if [ -f ../../$(TWIN_PRICES_MARK) ]; then find . -name '*.parquet' -newer ../../$(TWIN_PRICES_MARK); else find . -name '*.parquet'; fi); \
	if [ -n "$$files" ]; then \
		mkdir -p $$run && (cd landing/prices && rsync -rR $$files ../../$$run/) && echo "prices -> $$run"; \
	else echo "prices: nothing new"; fi
	touch $(TWIN_PRICES_MARK)

twin-pipeline: twin-up ## Run the pipeline (Bronze, Silver, Gold, vault, dbt, grants) on the twin now, without waiting for the sensor
	$(TWIN) exec dagster-code dagster job execute -m gridprice_orchestration -j pipeline_job

# dbt on the twin: dbt-spark in the Dagster image, on an in-process SparkSession (target twin).
# The project is mounted read-only, so dbt writes its target/ and logs/ to /tmp.
# Packages (dbt/packages.yml, pinned in package-lock.yml) install on the laptop into dbt/dbt_packages,
# which the twin's container sees through its read-only mount.
dbt-deps: ## Install the dbt packages (Elementary)
	cd dbt && uv run dbt deps

dbt-twin: twin-up dbt-deps ## Run dbt on the twin (CMD=build by default)
	$(TWIN) run --rm --no-deps -w /opt/gridprice/dbt \
		-v $(CURDIR)/dbt:/opt/gridprice/dbt:ro \
		-e DBT_TARGET_PATH=/tmp/dbt/target -e DBT_LOG_PATH=/tmp/dbt/logs \
		dagster-code dbt $(or $(CMD),$(DBT_CMD)) --profiles-dir . --target twin

# GDPR erasure on the twin (ADR 0013). The twin has no table update trigger, so the request target
# records the request and queues erasure_job through the webserver's workspace, like a run started
# from the UI; sensors then start the rebuild (pipeline_job) and erasure_verify_job. About 15 min.
TWIN_LAUNCH := $(TWIN) exec -T dagster-webserver dagster job launch -w workspace.yaml -l gridprice -j

twin-erasure-request: twin-up ## Ask the twin to erase a customer (CUSTOMER=C000123); queues erasure_job
	@echo "$(CUSTOMER)" | grep -Eqx 'C[0-9]{6}' || { echo "CUSTOMER must look like C000123" >&2; exit 2; }
	$(TWIN) run --rm --no-deps -w /tmp dagster-code python -m gridprice_orchestration.erasure $(CUSTOMER)
	$(TWIN_LAUNCH) erasure_job

twin-erasure-verify: twin-up ## Verify the twin's erasures again (after a failed rebuild and make twin-pipeline)
	$(TWIN_LAUNCH) erasure_verify_job

twin-erasure-audit: twin-up ## Show the twin's erasure requests and their audit trail
	$(MAKE) --no-print-directory twin-sql Q="SELECT r.customer_id, r.requested_at, a.step, a.at, round((unix_timestamp(a.at) - unix_timestamp(r.requested_at)) / 60, 1) AS minutes, a.row_counts FROM pii.erasure_requests r LEFT JOIN pii.erasure_audit a USING (request_id) ORDER BY r.requested_at, a.at"

twin-logs: ## Follow the twin's logs (SERVICE=dagster-code for one service)
	$(TWIN) logs -f $(SERVICE)

twin-down: ## Stop the twin (catalog, table files and Dagster history are kept)
	$(TWIN) --profile jobs --profile lineage down

twin-lineage-up: twin-up ## Start Marquez (UI http://localhost:3001, API :5002); pipeline runs send it lineage (ADR 0018)
	$(TWIN) --profile lineage up -d --wait marquez marquez-web

twin-lineage-down: ## Stop Marquez; its lineage stays in Postgres
	$(TWIN) --profile lineage stop marquez marquez-web

# Spike 2 runs in a one-off dagster-code container: its image has spark-pipelines' Python
# dependencies. Working dir /tmp, because Spark writes scratch files to the working directory.
# The service already mounts .twin/landing at /twin/landing.
SPIKE_RUN := $(TWIN) run --rm -w /tmp -v $(CURDIR)/spikes/auto_cdc:/opt/spike:ro
SPIKE_CDC := $(SPIKE_RUN) dagster-code

spike-auto-cdc: twin-up ## Spike 2: AUTO CDC (SCD1) with spark-pipelines on UC OSS, three CDC batches
	mkdir -p .twin/landing
	$(SPIKE_CDC) python /opt/spike/check.py reset
	$(SPIKE_CDC) python /opt/spike/check.py scd2
	for b in 1 2 3; do \
		echo "=== batch $$b ===" && mkdir -p .twin/landing/spike_auto_cdc && \
		cp spikes/auto_cdc/events/batch$$b.json .twin/landing/spike_auto_cdc/ && \
		$(SPIKE_CDC) /opt/spark/bin/spark-pipelines run --spec /opt/spike/spark-pipeline.yml && \
		$(SPIKE_CDC) python /opt/spike/check.py expect $$b || exit 1; \
	done

spike-auto-cdc-nouc: twin-up ## Spike 2 control: batch 1 on plain Delta, no Unity Catalog
	rm -rf .twin/landing/spike_auto_cdc && mkdir -p .twin/landing/spike_auto_cdc
	cp spikes/auto_cdc/events/batch1.json .twin/landing/spike_auto_cdc/
	$(SPIKE_RUN) -e SPARK_CONF_DIR=/opt/spike/nouc dagster-code \
		/opt/spark/bin/spark-pipelines run --spec /opt/spike/spark-pipeline.nouc.yml

# Spike 3 adds a second UC server with authorization on (uc-auth), so the main twin stays open.
SPIKE_GRANTS := $(TWIN) -f spikes/view_grants/compose.yml
GRANTS_RUN := $(SPIKE_GRANTS) run --rm -w /tmp -v $(CURDIR)/spikes/view_grants:/opt/spike:ro
MINT := java -cp "$$(cat server/target/classpath)" /opt/spike/Mint.java

spike-view-grants: twin-up ## Spike 3: can a UC OSS user read a view without SELECT on its base table?
	$(SPIKE_GRANTS) --profile spike up -d --wait --force-recreate uc-auth
	admin=$$($(SPIKE_GRANTS) exec -T uc-auth cat etc/conf/token.txt) && \
	analyst=$$($(SPIKE_GRANTS) exec -T uc-auth sh -c '$(MINT) analyst@gridprice.test') && \
	$(GRANTS_RUN) -e ADMIN_TOKEN="$$admin" dagster-code python /opt/spike/probe.py setup && \
	$(GRANTS_RUN) -e ANALYST_TOKEN="$$analyst" dagster-code python /opt/spike/probe.py analyst && \
	$(GRANTS_RUN) -e ADMIN_TOKEN="$$admin" -e ANALYST_TOKEN="$$analyst" dagster-code \
		python /opt/spike/probe.py control

# Phase 4 probe on uc-auth, before the twin turns authorization on: do schema and catalog grants
# reach their tables (future ones too), and does CREATE OR REPLACE keep a table's grants? Needs
# only uc-auth: the probe runs in a one-off dagster-code container (--no-deps). Ends with a
# restart of uc-auth, to see whether the admin token stays the same.
PROBE_RUN := $(SPIKE_GRANTS) run --rm --no-deps -w /tmp -v $(CURDIR)/spikes/twin_grants:/opt/probe:ro

probe-twin-grants: ## Phase 4 probe: how UC OSS grants inherit and survive a table rebuild
	mkdir -p .twin/warehouse
	$(SPIKE_GRANTS) --profile spike up -d --wait --force-recreate uc-auth
	admin=$$($(SPIKE_GRANTS) exec -T uc-auth cat etc/conf/token.txt) && \
	reader=$$($(SPIKE_GRANTS) exec -T uc-auth sh -c '$(MINT) reader@gridprice.test') && \
	engineer=$$($(SPIKE_GRANTS) exec -T uc-auth sh -c '$(MINT) engineer@gridprice.test') && \
	echo "$$admin" | cut -d. -f2 | python3 -c 'import base64, json, sys; s = sys.stdin.read().strip(); \
		print("admin token claims:", json.loads(base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))))' && \
	$(PROBE_RUN) -e ADMIN_TOKEN="$$admin" dagster-code python /opt/probe/probe.py setup && \
	$(PROBE_RUN) -e READER_TOKEN="$$reader" dagster-code python /opt/probe/probe.py reader && \
	$(PROBE_RUN) -e ENGINEER_TOKEN="$$engineer" dagster-code python /opt/probe/probe.py engineer && \
	$(SPIKE_GRANTS) --profile spike restart uc-auth && sleep 10 && \
	if [ "$$admin" = "$$($(SPIKE_GRANTS) exec -T uc-auth cat etc/conf/token.txt)" ]; then \
		echo "admin token after restart: same"; else echo "admin token after restart: CHANGED"; fi
	$(SPIKE_GRANTS) --profile spike stop uc-auth

# Spike 4: datacontract-cli runs through uvx, in its own environment, so it can't clash with
# databricks-connect in .venv.
DATACONTRACT := uvx --python 3.12 --from 'datacontract-cli[duckdb,databricks]==1.2.11' datacontract
CONTRACT := spikes/datacontract/bronze_prices.odcs.yaml
# Phase 4 probe in its own schema spike_erasure of the twin's catalog; the twin's real tables are
# only read.
probe-twin-erasure: twin-up ## Phase 4 probe: DELETE, REORG PURGE, time travel and VACUUM on UC OSS
	$(TWIN) run --rm --no-deps -w /tmp -v $(CURDIR)/spikes/twin_erasure:/opt/spike:ro \
		dagster-code python /opt/spike/probe.py

DC_RUN := $(TWIN) run --rm -w /tmp -v $(CURDIR)/spikes/datacontract:/opt/spike:ro

spike-datacontract: twin-up ## Spike 4: one ODCS contract on the twin (needs landing/prices from fetch-prices)
	$(DC_RUN) -v $(CURDIR)/landing:/opt/landing:ro dagster-code python /opt/spike/load_twin.py
	@echo "=== 1. external Delta table, by path (DuckDB)"
	$(DATACONTRACT) test --server twin_external $(CONTRACT)
	@echo "=== 2. managed Delta table, by path (DuckDB): fails, the table is catalog-managed"
	-$(DATACONTRACT) test --server twin_managed $(CONTRACT)
	@echo "=== 3. managed Delta table, through Unity Catalog (the twin's Spark session)"
	$(DC_RUN) dagster-code sh -c "uv pip install -q --python /opt/dagster/venv/bin/python \
		'datacontract-cli[dataframe]==1.2.11' && python /opt/spike/spark_test.py"

spike-datacontract-dev: ## Spike 4 on Databricks: HOST=<workspace host> WAREHOUSE_ID=<SQL warehouse id>
	DATACONTRACT_DATABRICKS_PROFILE=$(DATABRICKS_PROFILE) \
	DATACONTRACT_DATABRICKS_SERVER_HOSTNAME=$(HOST) \
	DATACONTRACT_DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/$(WAREHOUSE_ID) \
	$(DATACONTRACT) test --server dev $(CONTRACT)

# dbt on Databricks (PLAN.md Phase 3): dbt-databricks on the SQL warehouse, signed in with the
# CLI profile's OAuth login. The host, a short-lived access token and the warehouse ID come from
# the CLI at run time, so nothing is committed or stored. CMD= picks the dbt command (default
# build: seeds, models and tests in dependency order).
#
# The host goes without https://: dbt-databricks adds the scheme itself (with it, its workspace
# discovery probe went to https://https://..., 2026-12-02).
#
# SSL_CERT_FILE: certifi's CA bundle. The SQL connector verifies TLS with Python's default CA
# store, and a python.org Python on macOS has none until "Install Certificates.command" is run
# (CERTIFICATE_VERIFY_FAILED: self-signed certificate in certificate chain, 2026-12-02).
DBT_CMD ?= build
DBT_DATABRICKS_ENV = SSL_CERT_FILE="$$(uv run python -m certifi)" \
	DBT_DATABRICKS_HOST="$$(databricks auth describe -p $(DATABRICKS_PROFILE) -o json | jq -r '.details.host | sub("^https://"; "")')" \
	DBT_DATABRICKS_TOKEN="$$(databricks auth token -p $(DATABRICKS_PROFILE) | jq -r .access_token)" \
	DBT_DATABRICKS_WAREHOUSE_ID="$$(databricks warehouses list -p $(DATABRICKS_PROFILE) -o json | jq -r '.[0].id')"
DBT_DATABRICKS = cd dbt && $(DBT_DATABRICKS_ENV) uv run dbt

dbt-dev: dbt-deps ## Run dbt on Databricks dev (CMD=build by default; e.g. CMD=debug, CMD="test -s gold")
	$(DBT_DATABRICKS) $(or $(CMD),$(DBT_CMD)) --profiles-dir . --target dev

dbt-prod: dbt-deps ## Run dbt on Databricks prod (CMD=build by default)
	$(DBT_DATABRICKS) $(or $(CMD),$(DBT_CMD)) --profiles-dir . --target prod

# Elementary report: edr reads the results Elementary's package stored in marts_elementary (on
# every dbt run on that target) and writes one HTML file. Its own environment, since it brings
# its own dbt-databricks; same version as the package in dbt/packages.yml.
ELEMENTARY := uvx --python 3.12 --from 'elementary-data[databricks]==0.26.2' edr

elementary-report: ## Build the Elementary report from Databricks (ENV=dev or prod) into dbt/target/elementary
	mkdir -p dbt/target/elementary
	cd dbt && $(DBT_DATABRICKS_ENV) \
		$(ELEMENTARY) report --profiles-dir . --project-dir . --profile-target $(or $(ENV),dev) \
		--file-path target/elementary/report-$(or $(ENV),dev).html

# ODCS contracts (contracts/, PLAN.md Phase 3; ADR 0005). On Databricks, datacontract runs
# through the SQL warehouse, signed in with the CLI profile; host and warehouse come from the CLI.
# On the twin, through the twin's Spark session (contracts/test_twin.py). C= tests one contract.
DC_DATABRICKS = SSL_CERT_FILE="$$(uv run python -m certifi)" \
	DATACONTRACT_DATABRICKS_PROFILE=$(DATABRICKS_PROFILE) \
	DATACONTRACT_DATABRICKS_SERVER_HOSTNAME="$$(databricks auth describe -p $(DATABRICKS_PROFILE) -o json | jq -r '.details.host | sub("^https://"; "")')" \
	DATACONTRACT_DATABRICKS_HTTP_PATH="/sql/1.0/warehouses/$$(databricks warehouses list -p $(DATABRICKS_PROFILE) -o json | jq -r '.[0].id')"
CONTRACTS = $(or $(C),$(wildcard contracts/*.odcs.yaml))

contracts-twin: twin-up ## Test the ODCS contracts on the twin (C=<file> for one)
	$(TWIN) run --rm --no-deps -w /tmp -v $(CURDIR)/contracts:/opt/gridprice/contracts:ro \
		dagster-code python /opt/gridprice/contracts/test_twin.py $(addprefix /opt/gridprice/,$(C))

contracts-dev: ## Test the ODCS contracts on Databricks dev (C=<file> for one)
	@for c in $(CONTRACTS); do $(DC_DATABRICKS) $(DATACONTRACT) test --server dev $$c || exit 1; done

contracts-prod: ## Test the ODCS contracts on Databricks prod (C=<file> for one)
	@for c in $(CONTRACTS); do $(DC_DATABRICKS) $(DATACONTRACT) test --server prod $$c || exit 1; done

catalogs: ## Create the dev and prod catalogs (once, before the first deploy)
	infra/databricks/run-sql.sh infra/databricks/catalogs.sql

ci-identity: ## Create the gridprice-ci service principal that GitHub Actions signs in as
	infra/databricks/ci-identity.sh

roles: ## Create the engineer, analyst and auditor service principals (governance roles)
	infra/databricks/roles.sh

role-profile: ## Save a CLI profile that signs in as a role (ROLE=analyst|engineer|auditor|analyst-es; 7-day secret)
	infra/databricks/role-profile.sh $(ROLE)

sql-as: ## Run SQL as a role (ROLE=analyst SQL='SELECT ...'); needs make role-profile first
	DATABRICKS_PROFILE=gridprice-$(ROLE) infra/databricks/query.sh "$(SQL)"

erasure-tables: ## Create the erasure request and audit tables (ENV=dev|prod); once, before the erasure job's first deploy
	@echo "$(ENV)" | grep -Eqx 'dev|prod' || { echo "usage: make erasure-tables ENV=dev|prod" >&2; exit 2; }
	@# The job's table update trigger can't be created on a missing table (ADR 0011). The ingest
	@# job's governance task runs the same SQL on every run, so a dropped table comes back.
	sql=$$(mktemp) && sed 's/$${catalog}/gridprice_$(ENV)/g' governance/databricks/erasure.sql > "$$sql" && \
		infra/databricks/run-sql.sh "$$sql"; status=$$?; rm -f "$$sql"; exit $$status

erasure-request: ## Ask to erase a customer (ENV=dev|prod CUSTOMER=C000123); starts the erasure job
	@echo "$(ENV)" | grep -Eqx 'dev|prod' || { echo "usage: make erasure-request ENV=dev|prod CUSTOMER=C000123" >&2; exit 2; }
	@echo "$(CUSTOMER)" | grep -Eqx 'C[0-9]{6}' || { echo "CUSTOMER must look like C000123" >&2; exit 2; }
	infra/databricks/query.sh "INSERT INTO gridprice_$(ENV).pii.erasure_requests SELECT uuid(), '$(CUSTOMER)', current_timestamp(), current_user()"

erasure-audit: ## Show the erasure requests and their audit trail (ENV=dev|prod)
	@echo "$(ENV)" | grep -Eqx 'dev|prod' || { echo "usage: make erasure-audit ENV=dev|prod" >&2; exit 2; }
	infra/databricks/query.sh "SELECT r.customer_id, r.requested_at, a.step, a.at, round((unix_timestamp(a.at) - unix_timestamp(r.requested_at)) / 60, 1) AS minutes, a.row_counts FROM gridprice_$(ENV).pii.erasure_requests r LEFT JOIN gridprice_$(ENV).pii.erasure_audit a USING (request_id) ORDER BY r.requested_at, a.at"

rotate-ci-secret: ## New OAuth secret for gridprice-ci, stored as GitHub secrets (run on purpose)
	infra/databricks/rotate-ci-secret.sh

validate: ## Validate the bundle for both targets
	databricks bundle validate --strict -t dev -p $(DATABRICKS_PROFILE)
	databricks bundle validate --strict -t prod -p $(DATABRICKS_PROFILE)

deploy-dev: ## Deploy the bundle to the dev target
	databricks bundle deploy -t dev -p $(DATABRICKS_PROFILE)

deploy-prod: ## Deploy the bundle to the prod target
	databricks bundle deploy -t prod -p $(DATABRICKS_PROFILE)
