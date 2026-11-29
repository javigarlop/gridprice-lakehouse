# Dagster on the same Spark image as the spark service, so assets can open a SparkSession
# in-process: Java 21 and Spark 4.2.0 come from the base image. Its system Python is 3.10
# (Ubuntu 22.04) and Dagster 1.13 needs 3.11+, so uv installs its own Python 3.12, the
# version in pyproject.toml.
FROM spark:4.2.0-scala2.13-java21-python3-ubuntu

USER root
COPY --from=ghcr.io/astral-sh/uv:0.13.5 /uv /usr/local/bin/uv

# A venv keeps Dagster apart from the system Python. The .pth file puts the image's own pyspark
# and py4j on its path, so there's no second copy of pyspark to keep in step with Spark.
COPY requirements.txt /tmp/requirements.txt
ENV UV_PYTHON_INSTALL_DIR=/opt/python
RUN uv venv /opt/dagster/venv --python 3.12 --managed-python \
 && uv pip install --python /opt/dagster/venv/bin/python --no-cache -r /tmp/requirements.txt \
 && site="$(/opt/dagster/venv/bin/python -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])')" \
 && printf '%s\n' /opt/spark/python /opt/spark/python/lib/py4j-*-src.zip > "$site/spark.pth"

# PYSPARK_PYTHON: Python UDF workers must run the driver's Python version, not the system 3.10.
ENV PATH=/opt/dagster/venv/bin:$PATH \
    PYSPARK_PYTHON=/opt/dagster/venv/bin/python \
    DAGSTER_HOME=/opt/dagster/home
WORKDIR /opt/dagster/home
