# -*- coding: utf-8 -*-
"""PostgreSQL connector (psycopg2).

Source: SELECT with server-side cursor (named cursor,
fetch 5000 at a time) so big tables do not eat memory.
Sink: INSERT ... ON CONFLICT (2013: plain INSERT,
upsert came with PG 9.5 / 2016).
"""
import psycopg2
import psycopg2.extras

from dataflow.nodes import Source, Sink


class PostgresSource(Source):
    def __init__(self, dsn, sql, page_size=5000):
        self.dsn = dsn
        self.sql = sql
        self.page_size = page_size
        self.name = "pg:" + sql[:40]

    def process(self, rows_in):
        conn = psycopg2.connect(self.dsn)
        try:
            cur = conn.cursor(name="dataflow_src")
            cur.itersize = self.page_size
            cur.execute(self.sql)
            cols = [d[0] for d in cur.description]
            for row in cur:
                yield dict(zip(cols, row))
        finally:
            conn.close()


class PostgresSink(Sink):
    def __init__(self, dsn, table, columns, page_size=1000):
        self.dsn = dsn
        self.table = table
        self.columns = columns
        self.page_size = page_size
        self.name = "pgout:" + table
        self._buf = []
        self._conn = None

    def write(self, row):
        if self._conn is None:
            self._conn = psycopg2.connect(self.dsn)
        self._buf.append([row.get(c) for c in self.columns])
        if len(self._buf) >= self.page_size:
            self._flush()

    def _flush(self):
        sql = "INSERT INTO %s (%s) VALUES %%s" % (
            self.table, ", ".join(self.columns))
        psycopg2.extras.execute_batch(
            self._conn.cursor(), sql, self._buf,
            page_size=self.page_size)
        self._conn.commit()
        self._buf = []

    def process(self, rows_in):
        for r in rows_in:
            self.write(r)
        if self._buf:
            self._flush()
        self._conn.close()
        return []
