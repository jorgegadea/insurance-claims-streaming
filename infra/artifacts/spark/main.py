"""EMR Serverless entry point: main.py <command>[,<command>...] [spark_jobs options].

spark_jobs + clients (+ pure-Python pyyaml and delta) arrive as spark.submit.pyFiles;
settings come from driver env (KAFKA_BOOTSTRAP, KAFKA_AUTH, LAKE_ROOT) set by Terraform.
"""

import sys

from spark_jobs.__main__ import main

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
