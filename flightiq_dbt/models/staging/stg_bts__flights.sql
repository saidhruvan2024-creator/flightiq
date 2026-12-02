-- Week 1 placeholder: proves dbt can read the raw Parquet.
-- Week 2 replaces this with renaming, typing and schema contracts.
select
    "FlightDate"                       as flight_date_raw,
    "Reporting_Airline"                as carrier_code,
    "Flight_Number_Reporting_Airline"  as flight_number,
    "Origin"                           as origin_code,
    "Dest"                             as dest_code,
    "CRSDepTime"                       as scheduled_dep_hhmm_raw,
    "DepDelay"                         as dep_delay_raw,
    "ArrDelay"                         as arr_delay_raw,
    "Cancelled"                        as cancelled_raw,
    "Diverted"                         as diverted_raw,
    _file_sha256
from {{ source('bts', 'flights') }}
