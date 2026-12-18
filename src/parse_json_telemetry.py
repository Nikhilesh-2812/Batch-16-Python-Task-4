#######################################################################
# Script Name   : parse_json_telemetry.py
# Part          : Part 1 - JSON Cold-Chain Telemetry Parser
# Objective     : Read the cold-chain IoT telemetry JSON feed, flatten every
#                 nested sensor reading into one row, mark each reading as
#                 SAFE or EXCURSION_BREACH using the temperature limits from
#                 the configuration, and reload stg_json_cold_chain in one
#                 transaction.
# Created By    : Nikhilesh
# Created Date  : 18-12-26
# Modified Date : NIL
# Modified By   : NIL
#
# Comments (inputs we need to pass):
#   1. config/settings.ini  - [database]   host, port, dbname, user, password
#                             [paths]      json_input_file, sql_init_file, log_file
#                             [compliance] min_safe_temp_c, max_safe_temp_c
#   2. sql/create_semi_structured_tables.sql - creates the staging tables
#   3. data/incoming/cold_chain_telemetry.json - the sensor feed
#   No command-line arguments are needed. Run with:
#   python src/parse_json_telemetry.py
#######################################################################

# Pseudocode (Part 1 - JSON Cold-Chain Telemetry Parser):
#
#   Step 1 : Read settings.ini and start logging.
#   Step 2 : Connect to PostgreSQL and create the staging tables.
#   Step 3 : Read the JSON file (log the error and stop cleanly if malformed).
#   Step 4 : Flatten each shipment's readings into one row per reading.
#   Step 5 : Mark each reading SAFE or EXCURSION_BREACH using the limits.
#   Step 6 : Empty and reload stg_json_cold_chain in one transaction.
#   Step 7 : Log the row and excursion counts. Exit 0 on success, 1 on failure.


# =====================================================================
# IMPORTS
# =====================================================================
import configparser  # reads the settings.ini file
import json  # parses the JSON telemetry file
import logging  # writes log messages instead of print()
import sys  # gives access to stdout and to sys.exit()
from datetime import datetime  # parses sensor timestamps, builds the log file name
from pathlib import Path  # builds file paths that work on any operating system

from sqlalchemy import Engine, create_engine, text  # database connection and SQL


# =====================================================================
# PROJECT PATHS AND CONSTANTS
# =====================================================================
# The project folder: this file is in src/, so one level up is the project root
PROJECT_ROOT = Path(__file__).resolve().parents[1]
# Location of the settings file, built from the project root
CONFIG_FILE = PROJECT_ROOT / "config" / "settings.ini"
# Layout of the sensor timestamps in the JSON file, e.g. 2026-12-10 08:00:00
TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"

# SQL that empties the staging table (RESTART IDENTITY restarts record_id at 1)
TRUNCATE_SQL = text("TRUNCATE TABLE stg_json_cold_chain RESTART IDENTITY")
# SQL that inserts one reading; the :names are bind parameters filled from a dictionary
INSERT_SQL = text(
    "INSERT INTO stg_json_cold_chain "
    "(shipment_id, carrier_name, origin_hub, destination_site, "
    "sensor_timestamp, temp_celsius, compliance_status) "
    "VALUES (:shipment_id, :carrier_name, :origin_hub, :destination_site, "
    ":sensor_timestamp, :temp_celsius, :compliance_status)"
)


# =====================================================================
# STEP 1 : Configuration & Logging Setup - reads every setting from
#          config/settings.ini
# =====================================================================
def load_config() -> configparser.ConfigParser:
    """Read settings.ini and fail clearly if it is missing."""
    config = configparser.ConfigParser()  # empty settings holder
    # read() returns the list of files it managed to read; empty list = file missing
    if not config.read(CONFIG_FILE, encoding="utf-8"):
        raise FileNotFoundError(f"Config file not found: {CONFIG_FILE}")
    return config


# =====================================================================
# STEP 1 : Configuration & Logging Setup - reads the safe temperature
#          range from the [compliance] section as numbers
# =====================================================================
def load_compliance_limits(config: configparser.ConfigParser) -> tuple[float, float]:
    """Return (min_safe_temp_c, max_safe_temp_c)."""
    section = config["compliance"]  # the [compliance] section
    return section.getfloat("min_safe_temp_c"), section.getfloat("max_safe_temp_c")


# =====================================================================
# STEP 1 : Configuration & Logging Setup - builds the log file path:
#          the folder from settings.ini + script name + today's date
# =====================================================================
def build_log_path(config: configparser.ConfigParser) -> Path:
    """Return e.g. logs/parse_json_telemetry_20261218.log."""
    log_dir = (PROJECT_ROOT / config["paths"]["log_file"]).parent  # the logs/ folder
    return log_dir / f"{Path(__file__).stem}_{datetime.now().strftime('%Y%m%d')}.log"


# =====================================================================
# STEP 1 : Configuration & Logging Setup - sends every log message to
#          both the console and the log file
# =====================================================================
def setup_logging(log_file: Path) -> None:
    """Configure logging to stdout and to the log file."""
    log_file.parent.mkdir(parents=True, exist_ok=True)  # create logs/ if it is missing
    logging.basicConfig(
        level=logging.INFO,  # show INFO, WARNING and ERROR messages
        format="%(asctime)s [%(levelname)s] %(message)s",  # required log layout
        handlers=[
            logging.StreamHandler(sys.stdout),  # destination 1: the console
            logging.FileHandler(log_file, encoding="utf-8"),  # destination 2: the log file
        ],
    )


# =====================================================================
# STEP 2 : Schema Initialization - builds the connection URL, creates the
#          SQLAlchemy engine and tests that the database can be reached
# =====================================================================
def create_db_engine(config: configparser.ConfigParser) -> Engine:
    """Build the engine and check that the database is reachable."""
    db = config["database"]  # the [database] section
    # Connection address: postgresql+driver://user:password@host:port/database
    url = (
        f"postgresql+psycopg2://{db['user']}:{db['password']}"
        f"@{db['host']}:{db['port']}/{db['dbname']}"
    )
    engine = create_engine(url)  # prepares the connection manager (no login yet)
    with engine.connect():  # real login: a wrong password or stopped server fails here
        logging.info("Connected to database: %s", db["dbname"])
    return engine


# =====================================================================
# STEP 2 : Schema Initialization - runs create_semi_structured_tables.sql
#          so the staging tables exist before any data is loaded
# =====================================================================
def init_schema(engine: Engine, sql_file_path: Path) -> None:
    """Create the staging tables if they do not exist."""
    if not sql_file_path.exists():  # fail clearly if the SQL file is missing
        raise FileNotFoundError(f"SQL file not found: {sql_file_path}")
    sql_script = sql_file_path.read_text(encoding="utf-8")  # file -> one text string
    with engine.begin() as conn:  # transaction: all statements saved, or none
        conn.exec_driver_sql(sql_script)  # send the raw SQL to PostgreSQL
    logging.info("Successfully executed SQL script: %s", sql_file_path.name)


# =====================================================================
# STEP 3 : Safe Ingestion & Parse Exception Handling - loads the JSON file.
#          A malformed file is logged and returns None instead of crashing.
# =====================================================================
def read_json_file(json_path: Path) -> list | None:
    """Return the list of shipments, or None if the file cannot be parsed."""
    if not json_path.exists():  # fail clearly if the feed is missing
        raise FileNotFoundError(f"JSON input file not found: {json_path}")
    try:
        with json_path.open(encoding="utf-8") as json_file:  # open the file as text
            payload = json.load(json_file)  # text -> Python lists and dictionaries
    except json.JSONDecodeError as exc:  # the file is not valid JSON
        logging.error("Malformed JSON in %s: %s", json_path.name, exc)
        return None
    if not isinstance(payload, list):  # the feed must be a list of shipments
        logging.error("Unexpected JSON structure in %s: expected a list of shipments", json_path.name)
        return None
    return payload


# =====================================================================
# STEP 4 : Relational Flattening - safe lookup of a value inside a nested
#          object, e.g. shipment["carrier"]["name"]. Returns None (instead
#          of crashing) if the parent object or the key is missing.
# =====================================================================
def get_nested(item: dict, parent_key: str, child_key: str):
    """Return item[parent_key][child_key], or None if either is missing."""
    parent = item.get(parent_key) or {}  # missing or null parent -> empty dictionary
    return parent.get(child_key) if isinstance(parent, dict) else None


# =====================================================================
# STEP 4 : Relational Flattening - turns each shipment (with its nested
#          readings list) into one flat row per sensor reading
# =====================================================================
def flatten_shipments(shipments: list) -> list[dict]:
    """Return one dictionary per valid sensor reading."""
    records: list[dict] = []  # the flat rows
    skipped = 0  # readings that could not be used

    for shipment in shipments:  # each top-level shipment object
        if not isinstance(shipment, dict):  # ignore anything that is not an object
            logging.warning("Skipped a shipment entry that is not an object: %r", shipment)
            skipped += 1
            continue

        # Shipment-level details, repeated on every reading of this shipment
        metadata = {
            "shipment_id": shipment.get("shipment_id"),
            "carrier_name": get_nested(shipment, "carrier", "name"),
            "origin_hub": get_nested(shipment, "route", "origin_hub"),
            "destination_site": get_nested(shipment, "route", "destination_site"),
        }
        readings = shipment.get("readings") or []  # missing readings -> empty list

        # The database columns are NOT NULL, so a shipment with missing details is skipped
        missing = [name for name, value in metadata.items() if not value]
        if missing:
            logging.warning(
                "Skipped shipment %s (%d reading(s)): missing %s",
                metadata["shipment_id"], len(readings), ", ".join(missing),
            )
            skipped += len(readings)
            continue

        for reading in readings:  # each nested sensor reading
            try:
                # timestamp text -> datetime, temperature -> number
                sensor_timestamp = datetime.strptime(reading.get("timestamp"), TIMESTAMP_FORMAT)
                temp_celsius = float(reading.get("temp_celsius"))
            except (AttributeError, TypeError, ValueError):  # bad or missing value
                logging.warning("Skipped an invalid reading in shipment %s: %r", metadata["shipment_id"], reading)
                skipped += 1
                continue
            # one flat row = shipment details + this reading
            records.append({**metadata, "sensor_timestamp": sensor_timestamp, "temp_celsius": temp_celsius})

    logging.info("Flattened %d reading(s) from %d shipment(s); skipped %d", len(records), len(shipments), skipped)
    return records


# =====================================================================
# STEP 5 : Cold-Chain Rule Evaluation - decides whether one temperature
#          is safe. Outside the range (below the minimum or above the
#          maximum) is an excursion.
# =====================================================================
def classify_temperature(temp_celsius: float, min_safe: float, max_safe: float) -> str:
    """Return 'EXCURSION_BREACH' or 'SAFE'."""
    if temp_celsius < min_safe or temp_celsius > max_safe:  # outside the safe range
        return "EXCURSION_BREACH"
    return "SAFE"  # exactly 2.0 and 8.0 are still safe


# =====================================================================
# STEP 5 : Cold-Chain Rule Evaluation - adds compliance_status to every row
# =====================================================================
def evaluate_cold_chain(records: list[dict], min_safe: float, max_safe: float) -> list[dict]:
    """Return the rows with a compliance_status column added."""
    return [
        {**record, "compliance_status": classify_temperature(record["temp_celsius"], min_safe, max_safe)}
        for record in records  # one new dictionary per reading
    ]


# =====================================================================
# STEP 6 : Transactional Idempotent Load - empties stg_json_cold_chain and
#          inserts all rows in ONE transaction, so a re-run gives the same
#          result and a failure leaves the old data unchanged
# =====================================================================
def load_readings(engine: Engine, records: list[dict]) -> int:
    """Truncate the table, bulk insert the rows and return how many were inserted."""
    with engine.begin() as conn:  # transaction: commit on success, rollback on error
        conn.execute(TRUNCATE_SQL)  # step 1: remove the previous load
        conn.execute(INSERT_SQL, records)  # step 2: bulk insert (one statement, many rows)
    return len(records)


# =====================================================================
# PIPELINE : Runs the steps in order. Returns True on success, False if
#            the run had to stop (for example a malformed file).
# =====================================================================
def run_pipeline(engine: Engine, config: configparser.ConfigParser) -> bool:
    """Run the full JSON telemetry load."""
    min_safe, max_safe = load_compliance_limits(config)  # temperature limits

    # STEP 2 : Schema Initialization
    logging.info("step_2: Creating staging tables started")
    init_schema(engine, PROJECT_ROOT / config["paths"]["sql_init_file"])
    logging.info("step_2: Staging tables ready - completed successfully.")

    # STEP 3 : Safe Ingestion & Parse Exception Handling
    logging.info("step_3: Reading JSON telemetry file started")
    shipments = read_json_file(PROJECT_ROOT / config["paths"]["json_input_file"])
    if shipments is None:  # malformed file: already logged, stop cleanly
        return False
    logging.info("step_3: Reading JSON file completed successfully - %d shipment(s) found.", len(shipments))

    # STEP 4 : Relational Flattening
    logging.info("step_4: Flattening readings started")
    records = flatten_shipments(shipments)
    if not records:  # nothing usable: leave the table untouched
        logging.error("No valid readings found - nothing was loaded and the table was left unchanged")
        return False
    logging.info("step_4: Flattening completed successfully.")

    # STEP 5 : Cold-Chain Rule Evaluation
    logging.info("step_5: Cold-chain rule evaluation started (safe range %.1f to %.1f C)", min_safe, max_safe)
    records = evaluate_cold_chain(records, min_safe, max_safe)
    excursions = sum(1 for record in records if record["compliance_status"] == "EXCURSION_BREACH")
    logging.info("step_5: Cold-chain rule evaluation completed successfully.")

    # STEP 6 : Transactional Idempotent Load
    logging.info("step_6: Loading stg_json_cold_chain started")
    rows_loaded = load_readings(engine, records)
    logging.info("step_6: Loading stg_json_cold_chain completed successfully.")

    # Operational summary
    logging.info(
        "Summary: %d row(s) persisted into stg_json_cold_chain, %d excursion(s) detected",
        rows_loaded, excursions,
    )
    return True


# =====================================================================
# MAIN : Sets up configuration, logging and the database connection, runs
#        the pipeline and returns the exit code (0 = success, 1 = failure)
# =====================================================================
def main() -> int:
    # STEP 1 : Configuration & Logging Setup
    config = load_config()
    setup_logging(build_log_path(config))
    logging.info("parse_json_telemetry.py started at %s", datetime.now().strftime("%d/%m/%Y %H:%M:%S"))
    logging.info("step_1: Configuration loaded and logging initialised - completed successfully.")

    try:
        engine = create_db_engine(config)  # connect to PostgreSQL
        succeeded = run_pipeline(engine, config)  # run every step
    except Exception:
        logging.exception("Pipeline failed - see the error above")  # logs the full error
        return 1  # non-zero exit code tells the caller that the run failed
    if not succeeded:
        logging.error("Pipeline stopped before loading - see the messages above")
        return 1
    logging.info("Pipeline finished successfully.")
    return 0  # exit code 0 = success


# =====================================================================
# SCRIPT START : Runs main() only when this file is run directly and
#                passes its return value to the operating system as the
#                exit status
# =====================================================================
if __name__ == "__main__":
    sys.exit(main())
