# -*- coding: utf-8 -*-
"""MySQL connector (pymysql).

Same contract as pg.py: Source yields dicts, Sink
buffers and bulk-inserts.
"""
import pymysql
from pymysql.cursors import DictCursor, SSDictCursor

from dataflow.nodes import Source, Sink


class MysqlSource(Source):
    def __init__(self, dsn, sql, page_size=5000):
        # dsn: "host=...;port=3306;user=...;password=...;db=..."
        self.dsn = dsn
        self.sql = sql
        self.page_size = page_size
        self.name = "mysql:" + sql[:40]

    def process(self, rows_in):
        kw = dict(kv.split("=", 1) for kv in
                  self.dsn.split(";") if kv)
        conn = pymysql.connect(cursorclass=SSDictCursor,
                               **{k: v for k, v in kw})
        try:
            cur = conn.cursor()
            cur.execute(self.sql)
            for row in cur:
                yield dict(row)
        finally:
            conn.close()


class MysqlSink(Sink):
    def __init__(self, dsn, table, columns, page_size=1000):
        self.dsn = dsn
        self.table = table
        self.columns = columns
        self.page_size = page_size
        self.name = "mysqlout:" + table
        self._buf = []
        self._conn = None

    def write(self, row):
        if self._conn is None:
            kw = dict(kv.split("=", 1) for kv in
                      self.dsn.split(";") if kv)
            self._conn = pymysql.connect(**kw)
        self._buf.append(
            [row.get(c) for c in self.columns])
        if len(self._buf) >= self.page_size:
            self._flush()

    def _flush(self):
        sql = "INSERT INTO %s (%s) VALUES %%s" % (
            self.table, ", ".join(self.columns))
        cur = self._conn.cursor()
        cur.executemany(sql, self._buf)
        self._conn.commit()
        self._buf = []

    def process(self, rows_in):
        for r in rows_in:
            self.write(r)
        if self._buf:
            self._flush()
        self._conn.close()
        return []
