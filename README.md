# A1 ETL SQL

[English](README_ENG.md) · [Русский](README_RU.md) · [English (PDF)](README_ENG.pdf) · [Русский (PDF)](README_RU.pdf)

[View the `main` branch on GitHub](https://github.com/OctaDim/A1_ETL_SQL/tree/main)

**Partner call charges from CSV to Oracle, with data quality checks and a reporting mart for billing reconciliation.**

Partners upload a CSV through the web portal or HTTP API and receive a file ID. Airflow processes the queue on a schedule or at an operator's request. Each file report shows accepted and rejected rows, reasons for rejection and processing attempts. The mart holds current charges. Its history identifies the delivery that changed an amount or cancelled a call.

Follow a single record from the source CSV to a charge across FastAPI, Python ETL, Apache Airflow, Oracle 19c and Next.js. The demo includes repeat uploads, invalid rows and corrections.

In the demo, partners and staff share a web application and API. Roles determine available actions, and the server checks each partner's scope. For production, deploy separate external partner and internal operator services with their own addresses, network policies and accounts.

![Connections between the frontend, BFF, FastAPI, Airflow, Python ETL, the queue and Oracle 19c][screen-topology]

| Component | Standalone use | Dependencies |
|---|---|---|
| **Oracle 19c** | Run `./scripts/oracle-up.sh` and connect from a SQL client over TCPS | Docker and an Oracle profile. Stores and serves data independently of the HTTP services |
| **FastAPI** | Call the HTTP endpoints directly to upload files or read reports | Connects to Oracle at startup. Uploads require a private queue and tokens |
| **Frontend and BFF** | Run Next.js separately with HTTPS or as part of the local demo | FastAPI for uploads and reports, Airflow REST for runs and logs |
| **Airflow** | Operators can use its processes, REST API and web UI directly | DAGs need the project Python environment, Oracle and the queue. You can close the portal during processing |
| **Python ETL** | Run `python -m a1_service.etl` from a DAG or manually with `uv` | Reads the private queue and writes to Oracle. The scheduler automates execution |
| **Private CSV queue** | A directory shared by FastAPI and ETL | The API publishes files with metadata. Submit CSVs through the portal or API |

- [Startup and service addresses](#start)
- [End-to-end walkthrough](#demo)
- [Portal guide](#guide)
- [How the pipeline works](#architecture)
- [Operator runbook](#runbook)
- [Partner questions and pilot acceptance criteria](#pilot)
- [Code, tests and deployment](#code)
- [Complete API reference](#api-reference)

<a id="start"></a>

## Startup and service addresses

### Start the demo with the web interface

From the root of your clone, run:

```bash
./scripts/local-up.sh --demo
```

The demo requires Linux x86-64, a running Docker Engine with Docker Compose, `/dev/fuse` and `uv`. The first launch needs network access for the image and dependencies. Allow about 8 GB of Docker memory for Oracle. The script sets up Python 3.12, Oracle Autonomous Database Free 19c, FastAPI, Airflow 3.1.8 and the frontend. If needed, it downloads Node.js into the clone and builds the frontend from its lockfile.

Wait for **“Стенд готов к работе.”** (the stack is ready). The script checks SQL through the API, DAG activity, the Airflow heartbeat, sign-in and report access through the web gateway. Use the addresses printed by the script. The defaults below apply on the demo host.

| Interface | Address | Purpose |
|---|---|---|
| Web portal | [http://127.0.0.1:3000/](http://127.0.0.1:3000/) | Upload files, view reports, run ETL and browse operations |
| Swagger | [http://127.0.0.1:8000/docs](http://127.0.0.1:8000/docs) | Interactive FastAPI documentation |
| ReDoc | [http://127.0.0.1:8000/redoc](http://127.0.0.1:8000/redoc) | OpenAPI reference |
| SQL readiness | [http://127.0.0.1:8000/health](http://127.0.0.1:8000/health) | Test a query against Oracle |
| HTTP readiness | [http://127.0.0.1:8000/health/api](http://127.0.0.1:8000/health/api) | Check that the application responds |
| Airflow | [http://127.0.0.1:8080/](http://127.0.0.1:8080/) | Full orchestrator UI |
| Processing DAG | [http://127.0.0.1:8080/dags/partner_charges](http://127.0.0.1:8080/dags/partner_charges) | Graph, parameters and logs for `partner_charges` |
| Cleanup DAG | [http://127.0.0.1:8080/dags/partner_spool_cleanup](http://127.0.0.1:8080/dags/partner_spool_cleanup) | Logs for free-space checks and cleanup |
| Oracle Net | `tcps://127.0.0.1:1522/myatp_low.adb.oraclecloud.com` | Connect from a SQL client with server certificate verification |

The demo listens on loopback for local access. A separately deployed remote frontend uses its own HTTPS address and server configuration. See the deployment section below.

If a port is already in use, choose free ports in a separate clone before its first launch:

```bash
./scripts/local-up.sh --demo --frontend-port 13000 --api-port 18000 --airflow-port 18080 --oracle-port 11522
```

The clone remembers the initial ports. Repeat the command with the same parameters to reuse existing services and data. Stop the stack with `./scripts/local-up.sh --stop`. The Docker volume, Airflow history and local settings persist.

### Sign-in and roles

Open the web portal. On the **ETL-API demo sign-in** tab, select **Sign in** beside the desired account, then submit the prefilled form. Use **Sign out** to switch scenarios. The `RU` and `EN` controls in the top bar change the interface language and export headings.

| Demo account | What to try |
|---|---|
| `partner-111`, `partner-333` | Upload files, open your partner's reports and verify data isolation |
| `specialist-a1` | Select a partner in reports, start ETL, change the schedule and inspect tasks and logs |
| `administrator-a1` | Perform specialist operations, upload on a partner's behalf and open service interfaces |

After startup, test credentials for manual sign-in are in `.local/secrets/frontend-test-users.json`. Service tokens and keys are stored in the same private directory. The administrator and specialist also have demo access to Airflow and read access to Oracle.

![Demo sign-in screen with four accounts and role selection buttons][screen-demo]

![Sign-in confirmation with a prefilled username and masked password][screen-login]

After sign-in, the language switch stays next to the sign-out button. Signing out returns you to the demo account selector.

![English toolbar with EN and RU language controls and the sign-out button][screen-language]

<a id="demo"></a>

## End-to-end walkthrough

Start with a delivery whose result you know. A fresh demo already queues **25 synthetic files** for two partners, including corrections and structural errors. Use a separate CSV from the repository to reproduce the following example.

| Step | Action | Expected result |
|---|---|---|
| 1. Upload | Sign in as `partner-111`. Under **Partners**, select `examples/partner-csv/02-missing-and-negative-15.csv` and click **Upload files** | The file ID and queue status appear as soon as the upload completes |
| 2. Orchestrate | Sign in as `specialist-a1`. Open **ETL → Airflow run reports → Process files now** and confirm | A `partner_charges` run appears with the `select_scope` and `process_files` tasks |
| 3. Check quality | Under **ETL → Partner file reports → Files**, select the first partner and open the uploaded file | The validator **reads 15 rows, accepts 11 and rejects 4**. The report lists row numbers and reasons. A row can have several reasons |
| 4. Check publication | Select **Charge data mart**, choose **November 27, 2026** as the call date and optionally enter a subscriber ID | Find charges by subscriber and trace them to the source file |
| 5. Resubmit | Upload the same bytes for the same partner and run the queue again | You get a separate receipt. The processing attempt identifies the duplicate and links to the original through `duplicate_of` |
| 6. Inspect a correction | In **Correction history**, select the processing date of the initial demo files and click **Show changes** | Compare the before and after values for one `call_id` and open the file that supplied the change |

For a self-contained example, save the following as `charges.csv` in UTF-8. It contains two valid rows and one missing duration. Use the event date from the CSV for the mart and the actual upload date for the file list.

```csv
call_id,subscriber_id,start_time,duration_sec,cost,status
readme-1001,demo-501,2026-11-27T10:00:00,120,5.50,completed
readme-1002,demo-501,2026-11-27T10:15:00,60,2.10,completed
readme-1003,demo-502,2026-11-27T10:30:00,,1.25,completed
```

Under **API → CSV summary**, this example produces two successful records for `demo-501`, 180 seconds and a total of `7.600000000`. The quality report shows three rows read, two accepted and one rejected with `missing_duration_sec`.

<a id="guide"></a>

## Portal guide

Screenshots show the project UI in Chromium using synthetic web gateway responses. The quality figures come from running the project's validator on the sample CSV. Run IDs, states and timings in the screenshots are illustrative.

For a single file you can share or read offline, download [the English PDF](README_ENG.pdf). The Russian [README_RU.md](README_RU.md) also embeds its PNG screenshots for Markdown viewers that support `data:` images. The steps and diagram explanations are available as text.

### Partners — uploads and reports

![Partners tab with the CSV upload form and a table of file statuses][screen-upload]

1. Check the current limits above the upload form and choose one or more files. The portal supplies the partner context for partner accounts. Administrators choose a partner from the list.
2. Click **Upload files**. The browser sends the files one at a time and shows progress and a receipt for each. A pending file is waiting for ETL. Open **File report** in the receipt to view its details immediately.
3. In **Partner uploads**, set the receipt dates and click **Apply**. Click **Refresh list** to check the latest status, then open a file by name.
4. Inspect the status, size, attempts and quality results. For a queued file, return after the DAG runs and click **Refresh status**.

The form lists missing required fields. After a successful upload, the results table shows transfer progress, HTTP status, the file ID and a link to the report.

![Upload form indicating that a file must be selected][screen-upload-validation]

![HTTP 201 receipt with transfer progress and a link to the file report][screen-upload-receipt]

### ETL — partner file reports

Choose a partner and report type, set the period and click **Apply**. Both dates are inclusive in the portal. The calendar highlights days with data for the selected report. Click a date field, use the arrows to change months and select a day, or type a date. Use the page controls to move through longer results.

![Calendar highlighting days with report data][screen-calendar]

**Sorting.** Click a column arrow to sort the current page in descending order. Click again for ascending order and a third time to clear sorting. Hover over a control or heading for its tooltip.

![Upload table with sorting controls and a tooltip explaining sort order][screen-sorting]

| Report | Date to filter by | What to check |
|---|---|---|
| **Files** | CSV receipt | Status, latest attempt and acceptance rate. Click the filename for details |
| **Attempts and data quality** | CSV receipt | Latest attempts in the period. Open a file to see all its attempts |
| **Successful records** | Call start | Accepted `completed` from processed deliveries. Filter by subscriber ID |
| **Charge data mart** | Call start | Current version and source file for each successful charge. Filter by subscriber ID |
| **Correction history** | Time of change | Previous and new values, source of the change and call date. Filter by `call_id` |

**Attempts and data quality.** Select an attempt with rejected rows and open the file by ID.

![Latest processing attempts with rows read, accepted and rejected][screen-reports-attempts]

**Successful records.** Filter by subscriber and open the source report from a call row.

![Accepted calls with a subscriber filter and report link][screen-reports-calls]

**Charge data mart.** Check the current charge amount against the source record.

![Current charges with a filter and a link to the source delivery][screen-reports-mart]

**History.** Expand the before and after values. The call date shows when the event occurred, even if the correction arrived later.

![Charge history with an expanded before-and-after comparison][screen-reports-history]

**Files and attempt details.** Open the file and check its quality before inspecting charges.

![CSV file report showing a processing attempt, acceptance rate and rejection reasons][screen-quality]

Click a processing ID to compare attempts. **Data quality** shows rows read, acceptance rate and rejection count. Use rejection reasons to find individual rows. The subscriber summary and table of accepted completed calls help verify charges. **Charges added** and **Charges corrected** show changes for the selected attempt. Expand a change to inspect its fields.

![Charges added by the selected attempt][screen-charges-added]

![Adjustment dialog for an attempt with no adjustments][screen-charges-corrected]

**Export list** uses the selected period and the latest file attempts. **Export report** in a file report uses the selected attempt. PDF and CSV exports include all pages up to **10,000 rows per section**. The Read/Accepted percentage is `accepted / read`. A dash indicates no attempt or zero rows read. A partially processed file can show 100% when all rows read were accepted. Its status remains **Partially processed**.

![Export menu with PDF, CSV and email actions][screen-export-menu]

If the page cannot open the system folder picker, enable the browser's download location prompt and click **Download** in the dialog.

![Fallback dialog for saving a PDF or CSV][screen-export-save]

For **Email**, check the selected partner and confirm delivery. The file list is sent as CSV. A single-file report includes CSV and PDF. Configure SMTP and the partner's email address first. Demo accounts start with empty email addresses.

![Confirmation for emailing the file list to the partner's configured address][screen-export-confirm]

For settings and formats, see [frontend/README.md](frontend/README.md).

### ETL — Airflow runs

![Airflow run list and tasks for the selected partner_charges run][screen-airflow]

1. Open **Airflow run reports**. The table shows the ID, start time, duration, status and run type. Select a period or return to the all-time list.
2. Open a run, select the **`process_files`** task and an attempt, then click **Open log**. The portal shows a limited technical excerpt. Users with access to the run can open the full log in Airflow.
3. To process the queue immediately, click **Process files now** and confirm. This starts a run in `resume` mode.
4. To change the schedule, click **Set Airflow processing time**, enter `HH:MM` and save. By default the DAG runs daily at **03:00 in `Europe/Minsk`**. Airflow applies `partner_charges_processing_time` the next time it reads the DAG.

![Confirmation for processing the queue in resume mode][screen-airflow-trigger]

![Editing the daily processing time in Europe/Minsk][screen-airflow-schedule]

![A process_files task attempt and its available log messages][screen-airflow-log]

### API — interactive catalog

![API catalog showing a CSV summary, request form and HTTP 200 response][screen-api]

Open **API** and search by path, method or operation name. Review the description, parameters and example. Complete the required fields and click **Run request** to see the HTTP status and response below the form. For protected operations, the BFF supplies the partner token on the server. Staff choose a partner in the form. Partner accounts use their session scope.

- **CSV summary** — choose a file and compare the subscriber totals with the quality report. Python calculates the summary immediately.
- **Daily usage report** — enter `report_date=2026-11-01` to query the Oracle test data.
- **Phone with the best installment plan** and **Table count by prefix** — run without parameters and inspect the results and SQL timing.
- **Readiness checks** — staff can check FastAPI, Oracle and Airflow individually. Partners can check file intake readiness.
- **Partner operations** — supply a date, file ID and, where supported, attempt ID. For automated integrations, use the direct HTTP contract at the end of this guide.

To monitor cleanup, open `partner_spool_cleanup` in the native Airflow UI, select the latest scheduled run and inspect the `cleanup_partner_files` log. The portal's ETL tab shows `partner_charges` runs.

### Service interfaces and SQL

Administrators see **Airflow**, **DAG**, **Swagger** and **ReDoc** links. The local demo asks for confirmation before opening them. When quick access is enabled, Airflow and DAG links create a five-minute session. Remote installations configure link visibility and credential prompts separately for each resource.

![Confirmation before opening a service interface in the demo][screen-service-entry]

To connect a SQL client, get the address, service name and public certificate from startup output or `.oracle-local/one-to-one/connection.json`. Choose TCPS and enable `server_cert_dn` verification. For demo staff, use the quoted username `"administrator-a1"` or `"specialist-a1"` as shown in the Oracle guide and the corresponding password. Start by reading `ETL_TEST.PARTNER_ETL_FILES`, `ETL_TEST.PARTNER_CALLS` and `ETL_TEST.PARTNER_CALL_HISTORY`. [oracle/README.md](oracle/README.md)

<a id="architecture"></a>

## How the pipeline works

![Data flow from partner through FastAPI, Airflow and Python to Oracle and reports][screen-architecture]

```text
Partner portal ───────▶ Next.js BFF ──▶ FastAPI ◀── Partner HTTP client
                             │             │
                             │             ▼
                             │        Private CSV queue
                             │        File ID + SHA-256
                             ▼             │
                     Airflow partner_charges
                     select_scope → process_files
                                           │
                                           ▼
                                   Python validator
                                           │
                                           ▼
                   Oracle 19c · one transaction per file
                   ├─ Registry, attempts, accepted rows, rejections
                   ├─ PARTNER_CALLS · current charges
                   └─ PARTNER_CALL_HISTORY · previous and new values
                                           │
                                           ▼
                          FastAPI → BFF → reports and exports
```

| Stage | Implementation and observable result |
|---|---|
| **Extract** | FastAPI streams incoming bytes to a private directory and calculates SHA-256. Registration and ETL have separate statuses. If a transfer is interrupted, the queue can recover the received fragment |
| **Transform** | Python checks the header, encoding, types, timestamps, amounts, statuses and duplicates. Identical rows within a partner file count once. Different valid records with the same `call_id` in one file are rejected as conflicting. The worker reads in blocks and sends bounded batches to Oracle temporary tables. Duplicate checks span the entire file |
| **Load** | Oracle transfers accepted rows and errors from temporary tables, records history and applies changes with `MERGE`. Each file has its own transaction. Locking the partner row serializes changes for that partner |
| **Observe** | Airflow records runs and task attempts. Structured events include technical IDs, duration, processed and rejected row counts, failure indicators and queue age. The file report provides row-level detail |
| **Serve** | The BFF manages sessions and roles. FastAPI checks the token's partner binding. The browser and API expose file lists, quality results, history and the current mart |

Three identifiers distinguish delivery duplicates, task retries and charge versions.

```text
partner_id + SHA-256   → repeated delivery → separate file_id with a duplicate_of reference
file_id + run_id       → Airflow task retry → skip the already recorded attempt
partner_id + call_id   → charge version     → current value and history
```

The original receipt time determines correction order. A later valid `failed` removes the charge from current results and records the cancellation in history. The partner mart is separate from the tutorial `USAGE_*_HISTORY` tables. Billing integration and automatic reconciliation rules are agreed during the pilot.

### Intake, processing and storage limits

Streaming writes bytes to the private queue as they arrive. ETL reads CSV blocks and flushes batches of rows and errors to Oracle temporary tables to bound memory use. When a limit is exceeded, the service returns an intake error or records a row validation result. Evaluate capacity against the process count, CSV sizes and Oracle storage.

| Layer | Defaults and behavior |
|---|---|
| Streaming upload | **1 GiB per file**, `upload_max_bytes`. The BFF streams to FastAPI. Both the declared size and actual bytes received are checked |
| Concurrent uploads | **10 per process** in both the API and BFF, including up to **2 large uploads**. Files of **100 MiB** or more and transfers of unknown length count as large. When slots are full, the service returns `429`. Direct FastAPI requests also receive `Retry-After: 5` |
| Multipart and summary | The BFF's compatibility multipart route allows **8 MiB** per file. CSV summaries accept **1 MiB** with up to **2** simultaneous parses per FastAPI process. A lower global limit takes precedence |
| Transfer time | The BFF waits up to **30 minutes** for FastAPI on partner uploads. Proxies must support streaming and the configured request size and timeout |
| Disk queue | **8 GiB** quota with **2 GiB** free after reservation. Each request reserves `Content-Length` or the maximum file size. Insufficient space or quota returns `507` |
| CSV reads and writes | **256 KiB** read blocks and **64 KiB** per logical record. An Oracle batch holds up to **1,000 items** or **2 MiB** of estimated parameters. An oversized record stops parsing with `record_too_large` and preserves the parsed prefix |
| Worker and Oracle | Up to **2** file handlers per ETL process with a **512 MiB** virtual address space limit. One active DAG run. SQL calls time out after **300 s**. The Oracle owner's minimum DATA quota is **1,024 MiB** |
| Pilot sizing | Target **500,000 rows per file**. Capacity planning assumes **50 files per day** with **10,000 rows each** |
| Report retention | The profile specifies 60 days for attempt summaries and 30 days for row details. The mart and history use `null` for indefinite retention. These four settings describe planned Oracle retention. The cleanup DAG handles source files in the queue |

See [config/partner-etl.json](config/partner-etl.json) for defaults. Set `A1_ETL_LIMITS_FILE` to the same absolute path to a private JSON override for the API, BFF and Airflow. `A1_MAX_UPLOAD_BYTES` takes precedence for the maximum file size. Restart the services after changes and check the warning in the upload form.

<a id="runbook"></a>

## Operator runbook

### Where to find test CSVs

| Dataset | Location | How to use it |
|---|---|---|
| **Generated by `--demo`** | Under `Записи о начислениях/<file_id>/payload` in the clone. The adjacent `metadata.json` holds the CSV name, partner ID, SHA-256 and receipt time | Select the partner and first-launch date in reports. Find `demo-partner-111-…` or `demo-partner-333-…` and run ETL. These deliveries are already registered. A fresh demo creates two valid files at the end of each partner's series |
| **Manual uploads and report checks** | [examples/partner-csv/](examples/partner-csv). Generator at [scripts/generate_partner_csv.py](scripts/generate_partner_csv.py) | Upload `01-valid-10.csv` and `02-missing-and-negative-15.csv`, process the queue and compare their reports. Expect `10/10` and `11/15`. See [examples/partner-csv/README.md](examples/partner-csv/README.md) for the full dataset and expected errors |

To test resubmission with a generated sample, copy its `payload` to a directory outside the queue under the filename from `metadata.json`. Upload the copy through the portal and leave the queued original in place. Identical bytes from the same partner exercise deduplication.

### Daily checks

1. Check the latest scheduled Airflow run and the result of `process_files`. For a manual check, record the run ID.
2. Review expected partner deliveries by receipt date. Identify files stuck in the queue, partial files, rejections and duplicates.
3. Open reports with rejections. Compare row counts and reasons with partner expectations and agreed control data.
4. For changed charges, match the mart and history by `call_id`, then record the source delivery and attempt IDs. Use an authorized export channel to share the report.
5. For investigations, collect `partner_id`, `file_id`, the file attempt ID, `dag_run_id`, task name, try number and error code. Compare timestamps in one zone. The UI uses `Europe/Minsk` and the partner API uses UTC for technical dates.

### Troubleshooting

| Symptom | Check | Action |
|---|---|---|
| Portal fails to open | Actual port, startup output and frontend log | Check `./scripts/local-up.sh --demo` output in the same clone and verify host prerequisites |
| Oracle fails at startup | Docker Engine and Compose, `/dev/fuse`, port, memory and installation check report | Restore the required resource and restart with the same profile and volume |
| `/health/api` responds but `/health` returns 503 | TCPS, certificate, Oracle profile and API account | Restore the SQL connection and process the queue |
| Upload returned 202 or the file report is unavailable | `state`, `upload_complete`, API log and Oracle availability | For `queued`, wait for registration to recover and ETL to run. Request the full file from the partner if the transfer was incomplete |
| File is still pending after the scheduled time | DAG enabled, scheduler and DAG processor heartbeats, time zone and period | Inspect the log, resolve the cause and run the queue in `resume` mode |
| DAG run failed | `select_scope` or `process_files`, the specific attempt log, Oracle and queue access | For transient failures, `process_files` retries up to twice at five-minute intervals. After recovery, use `resume` |
| DAG succeeded with rejected rows | File report, rejection reasons and source row | Submit corrected content as a new delivery. A successful run may still reject data |
| CSV marked as a duplicate | SHA-256, partner and `duplicate_of` | Open the original report. To correct data, submit an updated file |
| Mart or history appears empty | Partner, filter, report date basis and call status | Use call date for the mart, change date for history and receipt date for files |
| Export or email failed | Selected period size, browser dialog, SMTP and recipient | Shorten the period if it exceeds the limit. Enable the browser folder picker or use the ETL-API dialog |
| Upload rejected with `413` | File size and transfer method | Stream large CSVs. If the streaming limit is exceeded, agree on smaller files or update the profile |
| Upload rejected with `429` | Occupied slots and large uploads | Retry when a slot opens. Honor `Retry-After` for direct API requests |
| Upload rejected with `507` | Queue quota, active reservations and free disk space | Check the cleanup log, restore capacity and retry |
| Disk is filling or the queue is growing | Private directory size, Oracle capacity, oldest file age and ETL throughput | Record the backlog, restore capacity and agree on retention before deleting sources |

Process logs are in `.local/api/logs/`, `.local/airflow/logs/` and `.local/frontend/logs/`. Local Airflow metadata is in `.local/airflow/`, stack settings in `.local/stack/`, the Oracle profile in `.oracle-local/one-to-one/` and received files in `Записи о начислениях/`. Retain original bytes for the agreed revalidation window.

### Source file cleanup

![Upload rejection reasons, queue processing and automatic cleanup conditions][screen-operations]

The `partner_spool_cleanup` DAG checks free space daily at **05:00 in `Europe/Minsk`**. Below the default threshold of **15% free space**, it removes source files older than **90 days**, oldest first, only when Oracle confirms a final attempt with a matching receipt. Oracle records and reports remain available. Cleanup waits for active ETL to finish. A manual cleanup DAG run skips the task. Before revalidating an old delivery, check for its `payload`. Request the file again if cleanup removed it.

### Retries and revalidation

- **`resume`** processes pending files and recovers stored deliveries for registration. Without a date, it considers the entire queue. With a date, it selects receipts from one day in `Europe/Minsk`. A retry of the same run skips successfully recorded attempts.
- **`revalidate`** requires a receipt date, includes previously processed files and records a new attempt and result. Use it after fixing validation rules or for an agreed recheck.
- In Airflow, open `partner_charges` and supply `mode` and `receipt_date` when triggering a manual run, for example `{"mode":"revalidate","receipt_date":"2026-11-27"}`. The portal's manual trigger uses `resume` without a date.

To run the same worker locally from the root of a configured full stack:

```bash
export A1_ORACLE_PROFILE="$PWD/.oracle-local/one-to-one/connection.json"
export A1_ORACLE_CREDENTIALS="$PWD/.local/secrets/oracle.json"
export A1_INBOX="$PWD/Записи о начислениях"

uv run --locked python -m a1_service.etl --mode resume --date 2026-11-27
# For an agreed recheck, replace resume with revalidate.
```

Substitute the desired receipt date. Use Airflow if you need a run in orchestrator history. The CLI records attempts in Oracle and writes structured events to process output.

<a id="pilot"></a>

## Partner questions and pilot acceptance criteria

| Topic | Agree on | Pilot acceptance check |
|---|---|---|
| Delivery | Export time and zone, days without files, number of parts, volumes, limits and response time for late arrivals | Deliver a daily batch on time and late. Measure receipt-to-report latency |
| Format | UTF-8, header, decimal amounts, currency, precision, time offset for `start_time` and allowed statuses | Run a signed-off set of reference files and compare totals |
| Completeness | Control row count, checksum, declared size or delivery manifest | Simulate an interrupted transfer and a truncated file ending on a complete row. The receipt SHA-256 identifies the stored bytes |
| Identifiers | Uniqueness scope of `call_id` and rules for retries, corrections, cancellations and historical deliveries | Repeat a delivery, change a charge, cancel it and verify both history and mart |
| Quality | Acceptable error rate, handling of structural errors, report recipients and delivery method | Process a file with valid and invalid rows and agree on expected file and row outcomes |
| Billing reconciliation | Matching keys, reference source, billing period, amount tolerances and discrepancy ownership | Reconcile an agreed period against reference data separately from the operational mart |
| Access and retention | Token issuance and rotation, allowed networks, personal data and retention of sources, logs and exports | Verify cross-partner access denial, authorized report delivery and revalidation within retention |
| Operations | Owners for retries, alerts, schedule changes and recovery, target latency and acceptable data loss | In a test environment, simulate an Oracle outage, recover the queue and measure latency at agreed volumes |

Before a live pilot, configure HTTPS and installation secrets, decide on retention and backup recovery, connect billing, and test load and alerts at the agreed volumes. The local demo uses synthetic data, an Oracle Docker volume, SQLite for Airflow metadata and a single local installation.

<a id="code"></a>

## Code, tests and deployment

| Area | Source | What to verify |
|---|---|---|
| Requirements | [_docs/Tasks.md](_docs/Tasks.md) | Two SQL exercises, a PL/SQL procedure, a Python exercise and the ETL architecture |
| FastAPI contract | [a1_service/api/](a1_service/api) | HTTP operations, partner scope, SQL timing, pagination and errors |
| Data quality | [a1_service/calls.py](a1_service/calls.py), [examples/partner-csv/](examples/partner-csv) | Corrupt encoding, malformed CSV, unfinished records, negative amounts and duplicates |
| Intake and loading | [a1_service/partner/](a1_service/partner), [a1_service/etl/runner.py](a1_service/etl/runner.py) | Streaming intake, SHA-256, queue recovery and per-file transactions |
| Orchestration | [partner_charges.py](orchestration/airflow/dags/partner_charges.py), [partner_spool_cleanup.py](orchestration/airflow/dags/partner_spool_cleanup.py) | Processing and cleanup schedules, scope selection, retries and stable run IDs |
| Oracle data model | [oracle/sql/](oracle/sql) | Separate accounts, SQL and PL/SQL, history and `MERGE` |
| Web interface | [frontend/](frontend) | Next.js App Router, server-side authorization, dashboards and exports |
| Checks | [tests/](tests), [frontend/tests/](frontend/tests) | Unit tests, Oracle and HTTP integration, and a browser scenario |

Run the following checks from the project root:

```bash
uv run --locked python -m pytest -q tests/unit
uv run --locked python -m tests.integration.test_oracle_integration
uv run --locked python -m tests.integration.test_service_integration
```

Integration checks require a configured local Oracle instance. The API check starts a separate HTTP process, uploads synthetic files and verifies partial intake, repeats, changes, rollback and partner isolation. Use a dedicated test stack.

In `frontend/`, prepare dependencies and run `npm run typecheck` and `npm test`. `npm run test:browser` needs Chromium and a running local demo. Browser setup, environment variables and the test URL are documented in [frontend/README.md](frontend/README.md).

For the full local stack **without the web interface**, prepare private `oracle.json`, `api-tokens.json`, `airflow-passwords.json` and `airflow-keys.json` in `.local/secrets/`. Set directory permissions to `0700` and file permissions to `0600`. Run `./scripts/local-up.sh`. Use separate clones for the demo and the stack with issued secrets. [docs/local-development.md](docs/local-development.md)

For a standalone Oracle instance, use `./scripts/oracle-up.sh`. To deploy the BFF separately, configure its canonical HTTPS origin, TLS certificate and key, private user and token configuration, and trusted API and Airflow addresses. Separate API and worker installations need a shared private inbox that supports atomic rename and `flock`. [oracle/README.md](oracle/README.md) · [frontend/README.md](frontend/README.md) · [docs/api-partner-etl.md](docs/api-partner-etl.md)

[screen-topology]: docs/readme-images/screen-topology.png
[screen-demo]: docs/readme-images/screen-demo.png
[screen-login]: docs/readme-images/screen-login.png
[screen-language]: docs/readme-images/screen-language.png
[screen-upload]: docs/readme-images/screen-upload.png
[screen-upload-validation]: docs/readme-images/screen-upload-validation.png
[screen-upload-receipt]: docs/readme-images/screen-upload-receipt.png
[screen-calendar]: docs/readme-images/screen-calendar.png
[screen-sorting]: docs/readme-images/screen-sorting.png
[screen-reports-attempts]: docs/readme-images/screen-reports-attempts.png
[screen-reports-calls]: docs/readme-images/screen-reports-calls.png
[screen-reports-mart]: docs/readme-images/screen-reports-mart.png
[screen-reports-history]: docs/readme-images/screen-reports-history.png
[screen-quality]: docs/readme-images/screen-quality.png
[screen-charges-added]: docs/readme-images/screen-charges-added.png
[screen-charges-corrected]: docs/readme-images/screen-charges-corrected.png
[screen-export-menu]: docs/readme-images/screen-export-menu.png
[screen-export-save]: docs/readme-images/screen-export-save.png
[screen-export-confirm]: docs/readme-images/screen-export-confirm.png
[screen-airflow]: docs/readme-images/screen-airflow.png
[screen-airflow-trigger]: docs/readme-images/screen-airflow-trigger.png
[screen-airflow-schedule]: docs/readme-images/screen-airflow-schedule.png
[screen-airflow-log]: docs/readme-images/screen-airflow-log.png
[screen-api]: docs/readme-images/screen-api.png
[screen-service-entry]: docs/readme-images/screen-service-entry.png
[screen-architecture]: docs/readme-images/screen-architecture.png
[screen-operations]: docs/readme-images/screen-operations.png
[screen-api-basics]: docs/readme-images/screen-api-basics.png
[screen-api-partner]: docs/readme-images/screen-api-partner.png
[screen-api-bff]: docs/readme-images/screen-api-bff.png
[screen-api-bff-app]: docs/readme-images/screen-api-bff-app.png
[screen-api-airflow]: docs/readme-images/screen-api-airflow.png

<a id="api-reference"></a>

## API reference

Partner integrations call FastAPI directly. The browser calls the same-origin BFF. Both contracts are documented below, with paths relative to each service root. A trailing `?` in a response field means the key may be absent. `null` means the key is present with an empty value.

### FastAPI · port 8000

Successful application operations return `data` and `db_elapsed_ms`. The tables describe `data`. `db_elapsed_ms` reports milliseconds or `null` when Oracle time is not measured. Composite reports sum the time of their SQL calls. Monetary values are decimal strings. Partner timestamps use UTC ISO 8601 and date-only values use `YYYY-MM-DD`.

**Common inputs**

| Parameter | Where and when required | Type and constraints |
|---|---|---|
| `Authorization` | Required header on protected routes | `Bearer <token>`. Up to 256 characters. The `read` or `upload` permission is bound to one partner |
| `X-A1-Expected-Partner` | Optional header on protected routes | Must match the token's partner. The response confirms the matched scope in `X-A1-Partner`. The BFF uses this check |
| Period | Both query parameters `from` and `to` are required where **Period** is listed | Dates in `YYYY-MM-DD` using `Europe/Minsk`, with `from < to` and interval `[from, to)`. For one day, set `to` to the following day |
| Page | Both query parameters are optional where **Page** is listed | `limit` is an integer from 1 to 500, default 100. `offset` is a nonnegative integer, default 0 |
| `file_id` | Required in paths, accepted as a query parameter only where listed | 32 lowercase hexadecimal characters |
| `attempt_id` | Optional query parameter where listed | Integer ≥ 1. Defaults to the file's latest attempt |
| `summary_offset`, `rejection_offset` | Optional query parameters where listed | Independent nonnegative integer offsets, default 0. The shared `limit` applies to each list |
| `subscriber_id`, `call_id` | Optional query parameters where listed | String filters up to 128 characters |

When present, `Content-Length` must contain 1–16 digits on the upload route. Errors usually include `detail` with a string or an array of validation errors. `401` indicates a missing or invalid token, `403` insufficient permission or a scope mismatch, `404` a missing file or attempt in the accessible scope, `422` invalid parameters, `503` an Oracle operation error and `500` another internal error. The intake readiness route returns its own diagnostic response on `503`.

#### Readiness, Oracle SQL and CSV summary

![Readiness, Oracle SQL, CSV summary and documentation routes][screen-api-basics]

| Method and path | Inputs and constraints | Response |
|---|---|---|
| `GET /health` | No parameters or token. Queries Oracle | `200` — `{ready: 1}` with measured `db_elapsed_ms`. `503` on Oracle error |
| `GET /health/api` | No parameters or token. Checks the FastAPI process without executing SQL | `200` — `{ready: true}`, `db_elapsed_ms: null` |
| `GET /api/v1/partner/upload/health` | Requires an `upload` token. No other parameters. Checks inbox write access and Oracle availability | `200` — `{ready: true}`, `503` — `{ready: false}`. Both return `db_elapsed_ms: null` |
| `GET /api/v1/phones/best-installment` | No parameters or token. Filters by installment plan `Y`, country `C%`, delivery on or after March 16, 2024, positive stock and at least two colors available. The lower ID wins ties on installment amount | `200` — `{phone_id: int, phone_name: string, initial_payment: string, color_count: int}` or `null` if no model qualifies |
| `GET /api/v1/usage/files/daily` | No token. Optional query `report_date` in `YYYY-MM-DD`. Defaults to the previous calendar day in `Europe/Minsk`. Demo date: `2026-11-01` | `200` — array of **UsageDailyRow**. `422` for an out-of-range date |
| `GET /api/v1/tables/prefix-count` | No parameters or token. Calls Oracle PL/SQL for the `DS` and `REF` prefixes | `200` — `{ds: int, ref: int, total: int, message: string}`. The procedure also writes the message through `DBMS_OUTPUT` |
| `POST /api/v1/calls/summary` | No token. Body is raw UTF-8 CSV in the format below. Recommended `Content-Type: text/csv`. Optional `Content-Length`. Maximum is the lower of `summary_max_bytes` (1 MiB) and `upload_max_bytes` (1 GiB). By default, two concurrent calculations are allowed. The first valid occurrence of `call_id` counts | `200` — `{subscriber_summary: SubscriberSummary[], quality: Quality}`, `db_elapsed_ms: null`. Data errors appear in `quality`. `400` for interrupted transfer, `413` for size limit exceeded |

**UsageDailyRow** contains `file_id: int`, `file_name: string`, `file_date: datetime`, `unique_subscribers: int`, `total_events: int`, `calls: int`, `call_minutes: number`, `sms: int`, `internet_mb: number`, `charge_without_discount: string`, `charge_with_discount: string`. `file_date` has no time zone offset. Minutes are seconds divided by 60. One megabyte is 1,000,000 bytes. The discounted amount is the charge minus the discount.

#### Partner file intake and report access

![Partner HTTP operations with their main inputs and results][screen-api-partner]

| Method and path | Inputs and constraints | Response |
|---|---|---|
| `POST /api/v1/partner/files` | Requires an `upload` token. Body is raw file bytes without multipart wrapping. Optional `Content-Length`. Streaming limit `upload_max_bytes` defaults to 1 GiB. Up to 10 uploads per process, including up to two of at least 100 MiB or unknown length. Override with `A1_ETL_LIMITS_FILE` or `A1_MAX_UPLOAD_BYTES`. Optional `X-Filename` defaults to `upload`. Optional `X-Filename-UTF8` takes precedence and uses percent-encoded UTF-8. The name is sanitized and truncated to 255 characters | `201` — `{file_id, state: "pending", upload_complete: true}`. `202` — `{file_id, state: "pending", upload_complete: false}` for a registered fragment or `{file_id, state: "queued"}` for deferred registration. `400` for invalid UTF-8 filename or length, `413` for excessive size, `429` with `Retry-After: 5` when slots are full, `507` for quota or disk space exhaustion. A disconnected client may miss the receipt |
| `GET /api/v1/partner/files` | `read` token, **Period**, **Page**, optional `order=oldest\|newest` defaulting to `oldest`. Date basis: `received_at` | `200` — `File[]`, including pending files and latest attempt metrics |
| `GET /api/v1/partner/files/{file_id}` | `read` token, required `file_id`, **Page** for the nested attempt list | `200` — `File + {attempts: Attempt[]}` with newest attempts first. Empty before processing |
| `GET /api/v1/partner/file-reports` | `read` token, **Period** by receipt date. Optional query `file_id`. Without it, use **Page**. With it, use `limit`, `summary_offset`, `rejection_offset` | `200` — `Attempt[]` for latest attempts in the period or `FileReport` for one file. `404` if the specified file has no report in the period |
| `GET /api/v1/partner/files/{file_id}/report` | `read` token, required `file_id`. Optional `attempt_id`, `limit`, `summary_offset`, `rejection_offset` | `200` — `FileReport` for the selected attempt. `404` when no accessible attempt exists |
| `GET /api/v1/partner/files/{file_id}/records` | `read` token, required `file_id`. Optional `attempt_id`, **Page** | `200` — `CallRecord[]` with `status: "completed"` in row-number order. `404` when the attempt is missing |
| `GET /api/v1/partner/files/{file_id}/history` | `read` token, required `file_id`. Optional `attempt_id`, `kind=created\|corrected` and **Page**. Omit `kind` to return both kinds | `200` — `FileChange[]` for the selected attempt. `404` if missing |
| `GET /api/v1/partner/calls` | `read` token, **Period** by `start_time`, optional `subscriber_id`, **Page** | `200` — array of `CallRecord + {file_id}` without `status`. Successful rows from latest attempts only, excluding duplicate files |
| `GET /api/v1/partner/mart` | `read` token, **Period** by `start_time`, optional `subscriber_id`, **Page** | `200` — `MartRow[]`, current successful charges |
| `GET /api/v1/partner/history` | `read` token, **Period** by `edited`, optional `call_id`, **Page** | `200` — `HistoryRow[]`, including cancellations, oldest changes first |
| `GET /api/v1/partner/available-days` | `read` token, **Period** of up to 32 days and required `report`. Values: `files`, `attempts`, `calls`, `mart`, `history`. `file_id` applies to `attempts`, `subscriber_id` to `calls` and `mart`, and `call_id` to `history` | `200` — sorted array of `YYYY-MM-DD` dates with data in `Europe/Minsk`. `422` for an invalid period or `report` |

**Object fields**

| Object | Fields |
|---|---|
| `File` | `file_id`, `filename`, `checksum` are strings, with a SHA-256 checksum. `received_at`, `created`, `updated` are timestamps. `byte_count: int`, `upload_complete: 0\|1`, `state: pending\|processed\|partial\|invalid\|duplicate`, `latest_attempt: int\|null`, `rows_read: int\|null`, `accepted: int\|null`, `rejected: int`, `corrected: int`. Before processing, `latest_attempt`, `rows_read` and `accepted` are `null` |
| `Attempt` | `attempt_id: int`, `file_id: string`, `mode_name: resume\|revalidate`, `state: processed\|partial\|invalid\|duplicate`, `rows_read`, `accepted`, `rejected`, `changed`, `corrected` are integer counters. `file_error: string\|null`, `duplicate_of: string\|null`, `created`, `updated` |
| `FileReport` | `Attempt` fields plus `added: int`, `subscriber_summary: SubscriberSummary[]`, `rejections: Rejection[]`, `reasons: map<string, int>`. A row number can appear with multiple rejection reasons |
| `SubscriberSummary` | `subscriber_id: string`, `successful_calls: int`, `duration_sec: int`, `cost: string` |
| `Quality` | `rows: int`, `accepted: int`, `rejected: int`, `reasons: map<string, int>`, `file_error: string\|null`. `rejected` counts rows and `reasons` counts failed checks |
| `Rejection` | `line_number: int` is the source row number, followed by `call_id: string\|null`, `reason: string` |
| `CallRecord` | `line_number: int`, `call_id: string`, `subscriber_id: string`, `start_time: datetime`, `duration_sec: int`, `cost: string`, and `status: "completed"` for `/records` |
| `ChargeSnapshot` | `subscriber_id: string`, `start_time: datetime`, `duration_sec: int`, `cost: string`, `status: completed\|failed`, `source_file: string` |
| `FileChange` | `line_number: int`, `call_id: string`, `changed_at: datetime`, `kind: created\|corrected`, `previous_values: ChargeSnapshot\|null`, `new_values: ChargeSnapshot`. For a new charge the previous value is `null` |
| `MartRow` | `ChargeSnapshot` with `status: "completed"` plus `id: int`, `call_id: string`, `created: datetime`, `updated: datetime` |
| `HistoryRow` | `id: int`, `call_row_id: int`, `call_id: string`, `source_file: string`, `start_time: datetime`, `previous_values: ChargeSnapshot`, `new_values: ChargeSnapshot`, `created: datetime`, `edited: datetime`, `updated: datetime`, `call_created: datetime` |

**Input CSV format.** Supply all six unique column names, separated by commas, in any order. Use UTF-8 with an optional BOM. A valid row has all six values. Partner ETL enforces the logical record limit `csv_record_max_bytes`, default 64 KiB.

| Column | Constraint |
|---|---|
| `call_id`, `subscriber_id` | Nonempty strings up to 128 characters with no control characters below code point 32 |
| `start_time` | ISO timestamp, for example `2026-11-27T10:00:00+03:00`. If the offset is omitted, `Europe/Minsk` applies |
| `duration_sec` | Integer seconds, `0 ≤ duration_sec < 10^18` |
| `cost` | Finite decimal with a period as decimal separator, `0 ≤ cost < 10^19`, up to 9 significant fractional digits |
| `status` | `completed` or `failed`, case normalized. `failed` can be valid. Successful-call summaries and the mart return `completed` |

#### FastAPI documentation routes

| Method and path | Inputs | Response |
|---|---|---|
| `GET /openapi.json`, `HEAD /openapi.json` | No required parameters | `200` — OpenAPI JSON for GET, headers only for HEAD |
| `GET /docs`, `HEAD /docs` | No required parameters | `200` — Swagger UI HTML for GET, headers only for HEAD |
| `GET /docs/oauth2-redirect`, `HEAD /docs/oauth2-redirect` | No server parameters. Swagger handles OAuth parameters in the browser | `200` — Swagger redirect HTML for GET, headers only for HEAD |
| `GET /redoc`, `HEAD /redoc` | No required parameters | `200` — ReDoc HTML for GET, headers only for HEAD |

#### Direct request examples

```bash
api=http://127.0.0.1:8000
curl -sS "$api/health"
curl -sS "$api/api/v1/usage/files/daily?report_date=2026-11-01"

curl -sS --data-binary @charges.csv -H 'Content-Type: text/csv' \
  "$api/api/v1/calls/summary"

read -rsp 'Upload token: ' A1_UPLOAD_TOKEN
printf '\n'
curl -sS --data-binary @charges.csv -H 'Content-Type: application/octet-stream' \
  -H "Authorization: Bearer $A1_UPLOAD_TOKEN" -H 'X-Filename: charges.csv' \
  "$api/api/v1/partner/files"
unset A1_UPLOAD_TOKEN

read -rsp 'Read token: ' A1_READ_TOKEN
printf '\n'
curl -sS --get -H "Authorization: Bearer $A1_READ_TOKEN" \
  --data-urlencode 'from=2026-11-27' --data-urlencode 'to=2026-11-28' \
  --data-urlencode 'limit=20' --data-urlencode 'order=newest' "$api/api/v1/partner/files"
unset A1_READ_TOKEN
```

Substitute the actual port and receipt period. The demo keeps the selected partner's read and upload tokens in private `.local/secrets/api-tokens.json`. Copy `file_id` from the upload response to request file details and reports.

### BFF web gateway · port 3000

The tables use the full `/api/bff` prefix. Protected operations require a session cookie. POST and PATCH require `Origin` matching the configured frontend origin. JSON requests use `Content-Type: application/json` with a **4 KiB** body limit unless the route specifies otherwise. BFF errors have the form `{error: string}`. `400` means invalid body or parameters, `401` no session or invalid credentials, `403` missing permission or incorrect origin, `413` body too large, `415` incorrect JSON content type, `422` parameters outside the contract, and `502/503` a dependency or configuration error. Additional codes appear below.

#### Sessions, catalog and service links

![Session, catalog, service access and export operations in the BFF][screen-api-bff]

| Method and path | Inputs and constraints | Response |
|---|---|---|
| `GET /api/bff/session` | Session optional. No parameters | `200` — `{user: User\|null, demo: bool, demoQuickSignIn: bool, links: Links\|null, services: Service[], demoRole?: string}`. `Service={target, requireCredentials: bool, href?: string}`, `Links={airflow?, dag?, apiDocs?: {swagger?, redoc?}}` |
| `POST /api/bff/login` | Required JSON fields `login` and `password`. Username: 1–64 characters matching `[A-Za-z0-9][A-Za-z0-9_.-]*`. Password: 1–128 characters | `200` — `{user: User}` and `Set-Cookie`. Session lasts eight hours. `429` for rate or concurrency limits |
| `POST /api/bff/logout` | No body required. Cookie if present | `204` with no body. Clears the cookie and, in demo mode, the browser's Airflow session |
| `GET /api/bff/demo` | Direct local demo with quick sign-in enabled. No parameters or session required | `200` — `{frontend: DemoAccount[], airflow: DemoAccount[]}`. `DemoAccount={login, password, description, email?}`. `404` when quick sign-in is unavailable |
| `GET /api/bff/upload-limits` | Session with `partner.upload` or `partner.upload_all`. No parameters | `200` — integer `maxFileBytes`, `maxConcurrentUploads`, `maxConcurrentLargeUploads` and `largeFileThresholdBytes`. Defaults respectively to 1,073,741,824, 10, 2 and 104,857,600. `503` on configuration error |
| `GET /api/bff/partners` | Session required. No parameters. Account permissions restrict the list | `200` — `{partners: string[], uploadPartners?: string[]}`. For users who can upload for all partners, the extra list contains partners with an upload token |
| `GET /api/bff/catalog` | Session required. No parameters. Contents depend on role and OpenAPI availability | `200` — `{operations: Operation[], degraded: bool}`. Operation fields are described below |
| `POST /api/bff/service-entry` | Requires `services.admin_links` and JSON `target=airflow\|dag\|swagger\|redoc`. `login` and `password` are required when reauthentication is enabled. The username must match the session | `200` — `{href: string}`. Airflow and DAG links in the demo issue temporary cookies for five minutes. `404` when no authorized link is available |
| `POST /api/bff/demo-service` | Same inputs and permission as `/service-entry`. Requires the direct demo profile | Same response as `/service-entry`. `404` outside the demo profile |

`User={login: string, partnerId?: string, permissions: string[]}`. `Operation={id, method, path, title, description?, parameters, responses, body, health, permission, example, allowed}`. `parameters` is an array of OpenAPI parameters. `responses` contains `{status, description, example?}`. `body` is `"file"` or `null`. `health` and `allowed` are booleans. Other scalar fields are strings.

#### Application operations through the BFF

![BFF operation identifiers and their workflows][screen-api-bff-app]

`POST /api/bff/app/{operation}` requires a session and an operation ID from the table. For reads and health checks the body is JSON `{params?: object, partnerId?: string}` up to **16 KiB**. Supply path and query parameters in `params` as strings up to 512 characters. Required fields and constraints match the FastAPI routes above. Staff reading partner data must supply `partnerId` from `/partners`. A partner session uses the account's `partnerId`.

| `operation` | Upstream operation and permission | Specific inputs and response |
|---|---|---|
| `api-health`, `health` | FastAPI `/health/api`, `/health`. Requires `reports.read_all` | No `params`. `200` — corresponding envelope, `503` — `{data: {ready: false}, db_elapsed_ms: null}` |
| `airflow-health` | Airflow and DAG status. Requires `reports.read_all` | No `params`. `200/503` — `{data: {ready, api, metadatabase, scheduler, dag_processor, partner_charges}, db_elapsed_ms: null}`. All values in `data` are booleans |
| `partner-upload-health` | FastAPI `/api/v1/partner/upload/health`. Partner session requires `partner.upload` | No `params`. `200/503` — `{data: {ready: bool}, db_elapsed_ms: null}` |
| `phones-best-installment`, `usage-daily`, `table-prefix-count` | Three Oracle operations from the FastAPI table. Requires `reports.read_all` | Same inputs and envelope. Pass `report_date` in `params` |
| `calls-summary` | `POST /api/v1/calls/summary`. Any valid session | Required `multipart/form-data` body with one `file` field. Maximum file size is the lower of `summary_max_bytes` (1 MiB) and `upload_max_bytes`. Multipart overhead allowance is 64 KiB. Returns the FastAPI response |
| `partner-upload` | `POST /api/v1/partner/files`. Requires `partner.upload` or `partner.upload_all` | Streaming `application/octet-stream` with optional `X-Filename-UTF8` up to 4,096 characters, or multipart with one `file`. For `partner.upload_all`, specify the partner in `X-A1-Upload-Partner` for streaming or in the `partnerId` multipart field. Streaming uses `upload_max_bytes` (1 GiB). Multipart uses the lower of the global limit and `multipart_upload_max_bytes` (8 MiB), plus up to 64 KiB overhead. Slots and a 30-minute upstream timeout are configurable. `201/202` — FastAPI receipt. `413`, `429` and `507` indicate intake limits |
| `partner-files`, `partner-file`, `partner-file-reports`, `partner-file-report`, `partner-file-records`, `partner-file-history` | Read the corresponding FastAPI file and attempt routes. Requires `partner.read` or `reports.read_all` | Same parameters, limits and schemas. Returns the FastAPI envelope |
| `partner-calls`, `partner-mart`, `partner-history`, `partner-available-days` | Read `/api/v1/partner/calls`, `/mart`, `/history`, `/available-days` relative to the partner prefix. Requires `partner.read` or `reports.read_all` | Same parameters, limits and schemas. Returns the FastAPI envelope |

Unknown `operation` returns `404`. The gateway validates read inputs against the OpenAPI schema and checks partner responses against the confirmed scope. Align BFF and FastAPI limits for streaming and multipart uploads.

#### Exports

`POST /api/bff/report-export` requires a session with report read access and the JSON field `action`.

| `action` | Required inputs | Response and limits |
|---|---|---|
| `csv`, `pdf` | `scope`, `locale=ru\|en` | `200` — file with `Content-Disposition: attachment`, `text/csv; charset=utf-8` or `application/pdf`. Limit of 10,000 rows per section, otherwise `422` |
| `email-preview` | `scope`, `locale=ru\|en` | `200` — `{available: true, confirmation: string}` or `{available: false, missing: ("smtp"\|"email")[]}`. At 500 active confirmations, returns `429` |
| `email-send` | `confirmation: string` from the preflight check | `200` — `{sent: true}`. Confirmation is single-use, bound to the login and valid for five minutes in the same BFF process. `409` if expired or settings change, `502` on SMTP failure |

For a list, `scope` is `{kind: "files", from, to, partnerId?}`. Dates are required and `to` is exclusive. For a file report, use `{kind: "file", fileId, attemptId?, partnerId?}`. `fileId` is 32 lowercase hexadecimal characters and `attemptId` is a positive JavaScript safe integer. `partnerId` is required for staff selecting a scope and comes from the account for a partner session. `partnerId` allows 1–64 Latin letters, digits, underscores and hyphens.

#### Airflow runs and schedules through the BFF

![BFF HTTP operations for Airflow runs, tasks, logs and schedules][screen-api-airflow]

These routes serve the `partner_charges` DAG. `runId` and `taskId` are required in their respective path segments. Length is 1–250 characters. `runId` accepts Latin letters, digits and `_.:+~-`. `taskId` accepts letters, digits and `_.-`. Values `.` and `..` are disallowed. URL-encode path segments.

| Method and path | Inputs and access | Response and limits |
|---|---|---|
| `GET /api/bff/airflow/runs` | `airflow.read`. Optional `limit` 1–100, default 20, and `offset` 0–1,000,000, default 0. Filtering requires both `from` and `to`, dates in `YYYY-MM-DD`, `from < to`, by start time in `Europe/Minsk`, end exclusive | `200` — `{runs: Run[], total: int}`, newest runs first |
| `POST /api/bff/airflow/runs` | `airflow.trigger` and required JSON `confirmationId` in UUID v4 format | `201` — `Run`. The same username and confirmation ID identify one run. Creates `resume` without a date |
| `GET /api/bff/airflow/run-days` | `airflow.read`, required `from` and `to` as for run lists, period up to 31 days | `200` — sorted dates with runs `string[]` |
| `GET /api/bff/airflow/runs/{runId}` | `airflow.read` or `airflow.trigger` for the caller's own manual run. Requires `runId` | `200` — `Run`, `404` if the run is missing or not yet available |
| `GET /api/bff/airflow/runs/{runId}/tasks` | `airflow.read`, required `runId` | `200` — `{tasks: Task[]}` |
| `GET /api/bff/airflow/runs/{runId}/tasks/{taskId}/tries` | `airflow.read`, required `runId` and `taskId` | `200` — `{tries: Task[]}` |
| `GET /api/bff/airflow/runs/{runId}/tasks/{taskId}/logs` | `airflow.read`, required `runId` and `taskId`. Optional `tryNumber` 0–100,000, default 1 | `200` — `{messages: string[]}`. Up to 40 unique safe messages from up to three log pages |
| `GET /api/bff/airflow/schedule` | `airflow.trigger`. No parameters | `200` — `{time: string}`, default `03:00` if the variable has not been created |
| `PATCH /api/bff/airflow/schedule` | `airflow.trigger`, required JSON with exactly one field `time`, `HH:MM` in range `00:00–23:59` | `200` — `{time: string}` after writing the Airflow variable. The DAG applies it on its next read |

`Run` contains `id: string`, `state: string\|null`, `startDate: datetime\|null`, `endDate: datetime\|null`, `duration: number\|null` in seconds, and `runType: string\|null`. `Task` contains `id`, `state`, `startDate`, `endDate`, `duration` of the same types, and `tryNumber: number\|null`. These routes can also return `404` when Airflow cannot find the requested object.

For BFF GET routes, Next.js supports HEAD with the same inputs and access and an empty response body. OPTIONS on each BFF route accepts no parameters and returns `204` and an `Allow` header listing methods. Unsupported methods return `405`.
