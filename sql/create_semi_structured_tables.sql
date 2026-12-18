CREATE TABLE IF NOT EXISTS stg_json_cold_chain (
    record_id          SERIAL PRIMARY KEY,
    shipment_id        VARCHAR(20) NOT NULL,
    carrier_name       VARCHAR(80) NOT NULL,
    origin_hub         VARCHAR(80) NOT NULL,
    destination_site   VARCHAR(80) NOT NULL,
    sensor_timestamp   TIMESTAMP NOT NULL,
    temp_celsius       NUMERIC(5, 2) NOT NULL,
    compliance_status  VARCHAR(20) NOT NULL,
    loaded_at          TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS stg_xml_supplier_asn (
    asn_line_id        SERIAL PRIMARY KEY,
    asn_id             VARCHAR(30) NOT NULL,
    supplier_name      VARCHAR(100) NOT NULL,
    dispatch_date      DATE NOT NULL,
    drug_code          VARCHAR(20) NOT NULL,
    batch_no           VARCHAR(30) NOT NULL,
    shipped_vials      INT NOT NULL,
    unit_cost_usd      NUMERIC(10, 2) NOT NULL,
    line_total_usd     NUMERIC(12, 2) NOT NULL,
    loaded_at          TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
