#######################################################################
# Script Name   : parse_xml_asn.py
# Part          : Part 2 - XML Supplier ASN Parser
# Objective     : Read the supplier Advance Shipping Notice (ASN) XML document,
#                 flatten its nested line items into one row per item, calculate
#                 each line total (vials x unit cost), and reload
#                 stg_xml_supplier_asn in one transaction.
# Created By    : Nikhilesh
# Created Date  : 18-12-26
# Modified Date : NIL
# Modified By   : NIL
#
# Comments (inputs we need to pass):
#   1. config/settings.ini  - [database] host, port, dbname, user, password
#                             [paths]    xml_input_file, sql_init_file, log_file
#   2. sql/create_semi_structured_tables.sql - creates the staging tables
#   3. data/incoming/supplier_asn.xml - the supplier shipping notice
#   No command-line arguments are needed. Run with:
#   python src/parse_xml_asn.py
#######################################################################

# Pseudocode (Part 2 - XML Supplier ASN Parser):
#
#   Step 1 : Read settings.ini, start logging and connect to PostgreSQL.
#   Step 2 : Read the XML file (log the error and stop cleanly if malformed).
#   Step 3 : Read the header details (ASN id, supplier, dispatch date).
#   Step 4 : Flatten each item into one row and calculate its line total.
#   Step 5 : Empty and reload stg_xml_supplier_asn in one transaction,
#            then log the row count and shipment total.


# =====================================================================
# IMPORTS
# =====================================================================
import configparser  # reads the settings.ini file
import logging  # writes log messages instead of print()
import sys  # gives access to stdout and to sys.exit()
import xml.etree.ElementTree as ET  # parses the XML document
from datetime import date, datetime  # dispatch date and the log file name
from pathlib import Path  # builds file paths that work on any operating system

from sqlalchemy import Engine, create_engine, text  # database connection and SQL


# =====================================================================
# PROJECT PATHS AND CONSTANTS
# =====================================================================
# The project folder: this file is in src/, so one level up is the project root
PROJECT_ROOT = Path(__file__).resolve().parents[1]
# Location of the settings file, built from the project root
CONFIG_FILE = PROJECT_ROOT / "config" / "settings.ini"
# Layout of the dispatch date in the XML file, e.g. 2026-12-12
DATE_FORMAT = "%Y-%m-%d"

# SQL that empties the staging table (RESTART IDENTITY restarts asn_line_id at 1)
TRUNCATE_SQL = text("TRUNCATE TABLE stg_xml_supplier_asn RESTART IDENTITY")
# SQL that inserts one line item; the :names are bind parameters filled from a dictionary
INSERT_SQL = text(
    "INSERT INTO stg_xml_supplier_asn "
    "(asn_id, supplier_name, dispatch_date, drug_code, batch_no, "
    "shipped_vials, unit_cost_usd, line_total_usd) "
    "VALUES (:asn_id, :supplier_name, :dispatch_date, :drug_code, :batch_no, "
    ":shipped_vials, :unit_cost_usd, :line_total_usd)"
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
# STEP 1 : Configuration & Logging Setup - builds the log file path:
#          the folder from settings.ini + script name + today's date
# =====================================================================
def build_log_path(config: configparser.ConfigParser) -> Path:
    """Return e.g. logs/parse_xml_asn_20261218.log."""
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
# STEP 1 : Configuration & Logging Setup - builds the connection URL,
#          creates the SQLAlchemy engine and tests the connection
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
# STEP 1 : Configuration & Logging Setup - runs the DDL script so the
#          staging tables exist (this script can run on its own)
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
# STEP 2 : Safe XML Document Ingestion - parses the XML file and returns
#          its root element. A malformed document is logged and returns
#          None instead of crashing.
# =====================================================================
def read_xml_file(xml_path: Path) -> ET.Element | None:
    """Return the root element, or None if the document cannot be parsed."""
    if not xml_path.exists():  # fail clearly if the document is missing
        raise FileNotFoundError(f"XML input file not found: {xml_path}")
    try:
        tree = ET.parse(xml_path)  # read and parse the whole document
    except ET.ParseError as exc:  # the file is not well-formed XML
        logging.error("Malformed XML in %s: %s", xml_path.name, exc)
        return None
    return tree.getroot()  # the <AdvanceShippingNotice> element


# =====================================================================
# STEP 3 : Attribute & Child Element Extraction - reads the notice-level
#          details: ASN id and supplier (attributes of the root element)
#          and the dispatch date (attribute of <ShipmentHeader>)
# =====================================================================
def extract_header(root: ET.Element) -> dict | None:
    """Return the header details, or None if something required is missing."""
    asn_id = root.get("asn_id")  # attribute of <AdvanceShippingNotice>
    supplier_name = root.get("supplier")  # attribute of <AdvanceShippingNotice>
    shipment_header = root.find("ShipmentHeader")  # child tag (None if absent)
    dispatch_text = shipment_header.get("dispatch_date") if shipment_header is not None else None

    # asn_id, supplier and dispatch date are NOT NULL in the table
    if not asn_id or not supplier_name or not dispatch_text:
        logging.error(
            "ASN header incomplete: asn_id=%r, supplier=%r, dispatch_date=%r",
            asn_id, supplier_name, dispatch_text,
        )
        return None
    try:
        dispatch_date: date = datetime.strptime(dispatch_text, DATE_FORMAT).date()  # text -> date
    except ValueError:
        logging.error("Invalid dispatch_date in the ASN header: %r", dispatch_text)
        return None
    return {"asn_id": asn_id, "supplier_name": supplier_name, "dispatch_date": dispatch_date}


# =====================================================================
# STEP 4 : Line-Item Flattening & Calculation - turns every <Item> into
#          one flat row: header details + item values, with the line total
#          calculated as vials x unit cost
# =====================================================================
def flatten_items(root: ET.Element, header: dict) -> list[dict]:
    """Return one dictionary per valid line item."""
    records: list[dict] = []  # the flat rows
    skipped = 0  # items that could not be used

    for item in root.findall("./Items/Item"):  # relative path: every <Item> under <Items>
        # findtext() returns the text inside a child tag (None if the tag is missing)
        drug_code = (item.findtext("drug_code") or "").strip()
        batch_no = (item.findtext("batch_no") or "").strip()
        try:
            shipped_vials = int(item.findtext("shipped_vials"))  # text -> whole number
            unit_cost_usd = float(item.findtext("unit_cost_usd"))  # text -> decimal number
        except (TypeError, ValueError):  # missing or not a number
            logging.warning("Skipped an item with an invalid quantity or cost: drug_code=%r", drug_code)
            skipped += 1
            continue
        if not drug_code or not batch_no:  # both are NOT NULL in the table
            logging.warning("Skipped an item with a missing drug_code or batch_no")
            skipped += 1
            continue

        records.append(
            {
                **header,  # asn_id, supplier_name, dispatch_date
                "drug_code": drug_code,
                "batch_no": batch_no,
                "shipped_vials": shipped_vials,
                "unit_cost_usd": unit_cost_usd,
                "line_total_usd": round(shipped_vials * unit_cost_usd, 2),  # line valuation
            }
        )

    logging.info("Flattened %d line item(s); skipped %d", len(records), skipped)
    return records


# =====================================================================
# STEP 5 : Transactional Database Persistence - empties stg_xml_supplier_asn
#          and inserts all line items in ONE transaction, so a re-run gives
#          the same result and a failure leaves the old data unchanged
# =====================================================================
def load_line_items(engine: Engine, records: list[dict]) -> int:
    """Truncate the table, bulk insert the rows and return how many were inserted."""
    with engine.begin() as conn:  # transaction: commit on success, rollback on error
        conn.execute(TRUNCATE_SQL)  # step 1: remove the previous load
        conn.execute(INSERT_SQL, records)  # step 2: bulk insert (one statement, many rows)
    return len(records)


# =====================================================================
# PIPELINE : Runs the steps in order. Returns True on success, False if
#            the run had to stop (for example a malformed document).
# =====================================================================
def run_pipeline(engine: Engine, config: configparser.ConfigParser) -> bool:
    """Run the full XML ASN load."""
    # STEP 1 (continued) : make sure the staging tables exist
    logging.info("step_1: Creating staging tables started")
    init_schema(engine, PROJECT_ROOT / config["paths"]["sql_init_file"])
    logging.info("step_1: Staging tables ready - completed successfully.")

    # STEP 2 : Safe XML Document Ingestion
    logging.info("step_2: Reading XML document started")
    root = read_xml_file(PROJECT_ROOT / config["paths"]["xml_input_file"])
    if root is None:  # malformed document: already logged, stop cleanly
        return False
    logging.info("step_2: Reading XML document completed successfully.")

    # STEP 3 : Attribute & Child Element Extraction
    logging.info("step_3: Reading ASN header started")
    header = extract_header(root)
    if header is None:  # incomplete header: already logged, stop cleanly
        return False
    logging.info(
        "step_3: ASN header read - %s from %s dispatched on %s",
        header["asn_id"], header["supplier_name"], header["dispatch_date"],
    )

    # STEP 4 : Line-Item Flattening & Calculation
    logging.info("step_4: Flattening line items started")
    records = flatten_items(root, header)
    if not records:  # nothing usable: leave the table untouched
        logging.error("No valid line items found - nothing was loaded and the table was left unchanged")
        return False
    logging.info("step_4: Flattening line items completed successfully.")

    # STEP 5 : Transactional Database Persistence
    logging.info("step_5: Loading stg_xml_supplier_asn started")
    rows_loaded = load_line_items(engine, records)
    logging.info("step_5: Loading stg_xml_supplier_asn completed successfully.")

    # Operational summary: row count and the total value of the shipment
    shipment_total = round(sum(record["line_total_usd"] for record in records), 2)
    logging.info(
        "Summary: %d row(s) loaded into stg_xml_supplier_asn, shipment valuation total $%s",
        rows_loaded, f"{shipment_total:,.2f}",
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
    logging.info("parse_xml_asn.py started at %s", datetime.now().strftime("%d/%m/%Y %H:%M:%S"))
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
