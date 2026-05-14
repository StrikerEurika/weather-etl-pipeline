FROM apache/airflow:2.9.1

# Install uv
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    && apt-get autoremove -yqq --purge \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Copy configuration files
COPY pyproject.toml uv.lock ./

# Use uv to install dependencies
# --system flag is used because we are in the airflow user environment 
# which already has a python environment we want to populate.
# --frozen ensures we use the exact versions in uv.lock
RUN uv pip install --no-cache --system --frozen .
