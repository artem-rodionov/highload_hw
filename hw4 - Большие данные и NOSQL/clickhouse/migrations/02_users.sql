CREATE USER analyst_ro IDENTIFIED WITH sha256_password BY 'aboba';

GRANT SELECT ON *.* TO analyst_ro;

CREATE SETTINGS PROFILE analyst_profile
    SETTINGS
        max_memory_usage = 2147483648,
        max_execution_time = 30,
        readonly = 1
    TO analyst_ro;


CREATE QUOTA limiter FOR INTERVAL 1 hour MAX queries = 100 TO analyst_ro;

