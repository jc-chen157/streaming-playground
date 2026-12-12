"""Check the pinned benchmark runtime before provisioning services."""
import sys

import jsonschema
import kafka
import pymysql
import yaml

assert sys.version_info[:2] == (3, 12)
jsonschema.validate(yaml.safe_load("value: 1"), {"type": "object"})
assert kafka.KafkaConsumer and pymysql.connect
