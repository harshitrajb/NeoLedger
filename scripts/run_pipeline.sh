#!/bin/bash

set -o pipefail

# Find the NeoLedger project directory.
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

# Check that the ETL pipeline exists.
if [[ ! -f "src/etl_pipeline.py" ]]; then
    echo "ERROR: src/etl_pipeline.py not found."
    exit 1
fi

# Activate the project's Python environment.
if [[ ! -f ".venv/bin/activate" ]]; then
    echo "ERROR: Python virtual environment not found."
    exit 1
fi

source .venv/bin/activate

# Create a timestamped log filename.
TIMESTAMP="$(date +"%Y%m%d_%H%M%S")"
LOG_FILE="logs/neoledger_${TIMESTAMP}.log"

echo "Starting NeoLedger pipeline..."
echo "Log file: $LOG_FILE"

# Run the ETL and save its output to the log.
if python -u src/etl_pipeline.py 2>&1 | tee "$LOG_FILE"; then
    echo "NeoLedger pipeline completed successfully." | tee -a "$LOG_FILE"
    exit 0
else
    PIPELINE_STATUS=$?
    echo "ERROR: NeoLedger pipeline failed with exit code $PIPELINE_STATUS." | tee -a "$LOG_FILE"
    exit "$PIPELINE_STATUS"
fi
