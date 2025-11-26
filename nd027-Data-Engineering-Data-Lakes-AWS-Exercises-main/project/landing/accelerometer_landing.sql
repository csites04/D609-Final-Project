CREATE EXTERNAL TABLE IF NOT EXISTS stedi.accelerometer_landing (
    timestamp bigint,
    x float,
    y float,
    z float,
    user string
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://stedi-project-sites/accelerometer/landing/'
TBLPROPERTIES ('has_encrypted_data'='false');
