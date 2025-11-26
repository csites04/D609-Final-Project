CREATE EXTERNAL TABLE IF NOT EXISTS stedi.customer_landing (
    serialNumber string,
    birthDay string,
    registrationDate bigint,
    customerName string,
    email string,
    shareWithPublicAsOfDate bigint,
    shareWithResearchAsOfDate bigint,
    shareWithFriendsAsOfDate bigint,
    user string,
    x float,
    y float,
    z float,
    Overweight string,
    TotalCharge float
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://stedi-project-sites/customer/landing/'
TBLPROPERTIES ('has_encrypted_data'='false');
