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
# We need README.md because it's referenced in pyproject.toml
COPY pyproject.toml uv.lock README.md ./

# Use uv to install dependencies
# We use -r pyproject.toml to install ONLY the dependencies
# and avoid trying to build the current directory as a package.
RUN uv pip install --no-cache --system -r pyproject.toml
ADD source dest