
FROM python:3.12.16-slim-bookworm

# Prevent Python from creating unnecessary cache files.
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

# Install Java 17, which Spark needs to run.
RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless && \
    rm -rf /var/lib/apt/lists/*

# Tell Spark where Java is installed.
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-arm64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Set the working directory inside the container.
WORKDIR /app

# Install Python dependencies.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy the application code and required data.
COPY src/ ./src/
COPY data/raw/ ./data/raw/
COPY tests/ ./tests/

# Create folders used by the pipeline.
RUN mkdir -p data/processed reports logs

# Start the NeoLedger ETL pipeline.
CMD ["python", "-u", "src/etl_pipeline.py"]
