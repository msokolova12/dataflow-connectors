dataflow-connectors
===================

Database and storage connectors for DataFlow: each
connector is a Source or Sink from `dataflow.nodes`.
Kept in a separate package so the core stays small and
the drivers stay optional.

Connectors
----------
    pg.py       PostgreSQL (psycopg2), Server-Side cursor
    mysql.py    MySQL (pymysql)
Install
-------

    pip install dataflow-connectors[pg]
    pip install dataflow-connectors[mysql]
