FROM apache/airflow:3.0.2-python3.12

# Install our deps via pyproject.toml. The base image already has Airflow at
# the exact constrained version, so pip will skip reinstalling it.
#
# Notes:
#   * `--chown=airflow:0` so the pip subprocess (running as airflow) can
#     create egg-info under /tmp/build.
#   * README.md is required because pyproject.toml declares `readme = ...`.
COPY --chown=airflow:0 pyproject.toml README.md /tmp/build/
COPY --chown=airflow:0 plugins /tmp/build/plugins
RUN pip install --no-cache-dir /tmp/build \
        --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.0.2/constraints-3.12.txt" \
    && rm -rf /tmp/build
