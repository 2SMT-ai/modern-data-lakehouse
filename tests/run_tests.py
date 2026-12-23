"""Lance pytest dans le contexte Spark :  docker compose run --rm spark-tests"""
import sys

import pytest

sys.path.insert(0, "/opt/jobs")
sys.exit(pytest.main(["/opt/tests", "-q", "-p", "no:cacheprovider"]))
