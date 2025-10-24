
# Accessing airflow via psql client
psql -U airflow -p 5432 -h localhost
#password: airflow

# psql commands
# list databases
\l 
# switch database
\c db_raw
\c db_analysis

# list tables
\dt+


# ----------------------------------------------
