#!/bin/bash
# Demo script for job_engine

set -e

# Colors
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${BLUE}========================================${NC}"
echo -e "${BLUE}  Job Engine Demo${NC}"
echo -e "${BLUE}========================================${NC}"
echo ""

# Clean up any existing database
echo -e "${YELLOW}Cleaning up...${NC}"
rm -f job_engine.db
echo ""

# Submit test jobs
echo -e "${GREEN}1. Submitting test jobs${NC}"
echo "---"
./venv/bin/engine submit --type uppercase_text --payload-json '{"text": "hello from demo"}'
./venv/bin/engine submit --type fail_n_times --payload-json '{"fail_count": 2}'
./venv/bin/engine submit --type sleep --payload-json '{"duration": 1}'
echo ""

# Submit batch jobs
echo -e "${GREEN}2. Submitting batch jobs${NC}"
echo "---"
./venv/bin/engine submit-batch ./examples/batch_jobs/
echo ""

# Check status
echo -e "${GREEN}3. Initial status${NC}"
echo "---"
./venv/bin/engine status
echo ""

# Start workers in background
echo -e "${GREEN}4. Starting 2 workers in background${NC}"
echo "---"
./venv/bin/engine run --workers 2 &
WORKER_PID=$!
echo "Worker PID: $WORKER_PID"
echo ""

# Wait for jobs to process
echo -e "${YELLOW}Waiting 5 seconds for jobs to process...${NC}"
sleep 5
echo ""

# Check status again
echo -e "${GREEN}5. Status after processing${NC}"
echo "---"
./venv/bin/engine status
echo ""

# Stop workers
echo -e "${YELLOW}Stopping workers...${NC}"
kill $WORKER_PID 2>/dev/null || true
wait $WORKER_PID 2>/dev/null || true
echo ""

# Wait a bit for retries to schedule
echo -e "${YELLOW}Waiting 3 seconds for retries...${NC}"
sleep 3

# Restart workers
echo -e "${GREEN}6. Restarting workers (automatic recovery)${NC}"
echo "---"
./venv/bin/engine run --workers 2 &
WORKER_PID=$!
echo "Worker PID: $WORKER_PID"
echo ""

# Wait for remaining jobs
echo -e "${YELLOW}Waiting 10 seconds for remaining jobs...${NC}"
sleep 10
echo ""

# Final status
echo -e "${GREEN}7. Final status${NC}"
echo "---"
./venv/bin/engine status
echo ""

# Stop workers gracefully
echo -e "${YELLOW}Stopping workers gracefully...${NC}"
kill -INT $WORKER_PID 2>/dev/null || true
wait $WORKER_PID 2>/dev/null || true
echo ""

# Show metrics
echo -e "${GREEN}8. Metrics${NC}"
echo "---"
./venv/bin/engine metrics
echo ""

echo -e "${BLUE}========================================${NC}"
echo -e "${BLUE}  Demo Complete${NC}"
echo -e "${BLUE}========================================${NC}"
