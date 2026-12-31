
#!/bin/bash

# Stop if any command fails.
set -euo pipefail

# Find the project root.
PROJECT_ROOT="$(cd "$(dirname "$0")" && pwd)"

# Move into the project directory.
cd "$PROJECT_ROOT"

# Set the pipeline environment.
NEOLEDGER_ENV="${NEOLEDGER_ENV:-development}"

echo "Running environment: $NEOLEDGER_ENV"

# Activate Python virtual environment.
source .venv/bin/activate

# Create logs directory if it does not exist.
mkdir -p logs

# Generate timestamp for the log filename.
TIMESTAMP=$(date +"%Y%m%d_%H%M%S")

LOG_FILE="logs/etl_${TIMESTAMP}.log"

echo "Starting NeoLedger ETL..."
echo "Log file: $LOG_FILE"

# Execute ETL and capture output.
python src/etl_pipeline.py 2>&1 | tee "$LOG_FILE"

echo "NeoLedger ETL finished successfully."