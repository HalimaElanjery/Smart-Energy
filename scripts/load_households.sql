CREATE TABLE IF NOT EXISTS households (
  lcl_id            text PRIMARY KEY,
  tariff            text NOT NULL,
  first_reading_utc timestamp,
  last_reading_utc  timestamp,
  n_readings        bigint
);
TRUNCATE households;
COPY households FROM '/tmp/households.csv' WITH (FORMAT csv, HEADER true);
