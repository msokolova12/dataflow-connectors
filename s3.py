# -*- coding: utf-8 -*-
"""S3 sink (boto3, 2016).

Collects rows and writes one JSON lines object per
pipeline run. (2013-2015 we only had pg/mysql; S3
appeared when the dashboards moved off EC2.)
"""
import json

import boto3
from dataflow.nodes import Sink


class S3JsonSink(Sink):
    def __init__(self, bucket, key, region_name=None):
        self.bucket = bucket
        self.key = key
        self.region_name = region_name
        self.name = "s3:" + bucket + "/" + key
        self._rows = []

    def write(self, row):
        self._rows.append(row)

    def process(self, rows_in):
        for r in rows_in:
            self.write(r)
        client = boto3.client("s3",
                              region_name=self.region_name)
        body = "\n".join(json.dumps(r, ensure_ascii=False)
                          for r in self._rows)
        client.put_object(
            Bucket=self.bucket, Key=self.key,
            Body=body.encode("utf-8"),
            ContentType="application/x-ndjson")
        return []
