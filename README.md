# JSON and XML Parser

Loads two semi-structured feeds into PostgreSQL staging tables.

| Script | Input | Output table |
| :--- | :--- | :--- |
| `src/parse_json_telemetry.py` | `data/incoming/cold_chain_telemetry.json` (IoT temperature readings) | `stg_json_cold_chain` |
| `src/parse_xml_asn.py` | `data/incoming/supplier_asn.xml` (supplier shipping notice) | `stg_xml_supplier_asn` |

- The JSON parser flattens each shipment's nested readings into one row per reading and marks
  every reading `SAFE` or `EXCURSION_BREACH` using the temperature limits in `settings.ini`.
- The XML parser flattens each `<Item>` into one row and calculates `line_total_usd`
  (vials x unit cost).
- Both scripts empty their table and reload it in one transaction, so they are safe to run again.
  Both exit with status code 0 on success and 1 on failure.

## Setup
1. Install PostgreSQL and create the database and user (see `config/settings.example.ini`).
2. Copy `config/settings.example.ini` to `config/settings.ini` and fill in the real values.
3. Install the packages: `pip install -r requirements.txt`
4. Run: `python src/parse_json_telemetry.py` and `python src/parse_xml_asn.py`

Logs are written to the `logs/` folder, one file per script and day.
