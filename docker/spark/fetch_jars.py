"""Download jars.txt from Maven Central into PySpark's jars dir, verifying SHA-1."""

import hashlib
import pathlib
import sys
import time
import urllib.error
import urllib.request

import pyspark

REPO = "https://repo1.maven.org/maven2"
dest = pathlib.Path(pyspark.__file__).parent / "jars"


def get(url: str, attempts: int = 6) -> bytes:
    """Retry 429/5xx with exponential backoff (Maven Central rate-limits bursts)."""
    for i in range(attempts):
        try:
            return urllib.request.urlopen(url, timeout=60).read()
        except urllib.error.HTTPError as exc:
            if (exc.code != 429 and exc.code < 500) or i == attempts - 1:
                raise
        except urllib.error.URLError:
            if i == attempts - 1:
                raise
        time.sleep(2**i)
    raise AssertionError("unreachable")


for line in pathlib.Path(sys.argv[1]).read_text().splitlines():
    line = line.strip()
    if not line or line.startswith("#"):
        continue
    group, artifact, version = line.split(":")
    name = f"{artifact}-{version}.jar"
    url = f"{REPO}/{group.replace('.', '/')}/{artifact}/{version}/{name}"
    data = get(url)
    expected = get(url + ".sha1").decode().split()[0]
    if hashlib.sha1(data).hexdigest() != expected:
        sys.exit(f"checksum mismatch: {name}")
    (dest / name).write_bytes(data)
    print(f"added {name}")
