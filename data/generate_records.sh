#!/usr/bin/env bash
set -e

OUTPUT_FILE="/data/cdr_data.csv"
TOTAL_ROWS=2000000
WHALE_ROWS=250000      # >= 10%
OTHER_ROWS=$((TOTAL_ROWS - WHALE_ROWS))

echo "Generating CDR data at $OUTPUT_FILE ..."
rm -f "$OUTPUT_FILE"

# header (optional, we will handle header in Spark)
echo "caller_id,receiver_id,duration_sec,tower_id,timestamp,call_type,charge_amount" >> "$OUTPUT_FILE"

PYTHON_CODE=$(cat << 'PYEOF'
import random, time, datetime, sys

output_file = sys.argv[1]
total_rows = int(sys.argv[2])
whale_rows = int(sys.argv[3])
other_rows = total_rows - whale_rows

caller_prefix = "caller_"
receiver_prefix = "receiver_"
tower_prefix = "tower_"
call_types = ["VOICE", "SMS", "DATA"]

start_ts = int(time.mktime(datetime.datetime(2024, 1, 1).timetuple()))
end_ts = int(time.mktime(datetime.datetime(2024, 12, 31).timetuple()))

def random_ts():
    ts = random.randint(start_ts, end_ts)
    return datetime.datetime.utcfromtimestamp(ts).isoformat()

whale_id = "caller_whale_001"

with open(output_file, "a") as f:
    # Whale caller rows
    for _ in range(whale_rows):
        caller_id = whale_id
        receiver_id = receiver_prefix + str(random.randint(1, 100000))
        duration_sec = max(1, int(random.gauss(180, 60)))
        tower_id = tower_prefix + str(random.randint(1, 500))
        timestamp = random_ts()
        call_type = random.choice(call_types)
        charge_amount = round(max(0.01, duration_sec * random.uniform(0.001, 0.01)), 4)
        f.write(f"{caller_id},{receiver_id},{duration_sec},{tower_id},{timestamp},{call_type},{charge_amount}\n")

    # Other callers
    for i in range(other_rows):
        caller_id = caller_prefix + str(random.randint(1, 500000))
        receiver_id = receiver_prefix + str(random.randint(1, 500000))
        duration_sec = max(1, int(random.gauss(120, 80)))
        tower_id = tower_prefix + str(random.randint(1, 500))
        timestamp = random_ts()
        call_type = random.choice(call_types)
        charge_amount = round(max(0.01, duration_sec * random.uniform(0.001, 0.02)), 4)
        f.write(f"{caller_id},{receiver_id},{duration_sec},{tower_id},{timestamp},{call_type},{charge_amount}\n")
PYEOF
)

python - << PYEOF "$OUTPUT_FILE" "$TOTAL_ROWS" "$WHALE_ROWS"
$PYTHON_CODE
PYEOF

echo "CDR data generated."

