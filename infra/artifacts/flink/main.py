"""Managed Service for Apache Flink entry point (runtime property `python = main.py`).

The application zip carries our packages and their pure/manylinux dependencies under
site-packages/ (also listed as `pyFiles`, so the Python workers get them too). The job reads
its configuration from the runtime properties (flink_jobs/core/runtime_config.py).
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "site-packages"))

from flink_jobs.claims_job import main

if __name__ == "__main__":
    main()
