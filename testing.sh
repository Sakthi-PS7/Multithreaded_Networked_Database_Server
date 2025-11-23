#!/usr/bin/env bash
#
#
# Usage:
#   chmod +x testing.sh
#   ./testing.sh
#

PORT=5001

(
  # Wait 8 seconds, print stats (should be after Test 5)
  sleep 8
  echo "stats"

  # Finally, wait 8 seconds, then send quit
  sleep 8
  echo "quit"
) | valgrind --leak-check=full --track-origins=yes ./dbserver "$PORT" || echo "SERVER FAILED" &

# Capture the PID of the background server process.
SERVER_PID=$!

# Step 2: Give the server a moment to start up.
sleep 2

# Step 3: TEST 1 - Single set/get/delete
echo "TEST 1: Single set/get/delete"
./dbtest --port="$PORT" --set "key1" "Hello1"
./dbtest --port="$PORT" --set "key2" "Hello2"
./dbtest --port="$PORT" --get "key2"
./dbtest --port="$PORT" --delete "key2"

# Step 4: TEST 2 - Handling data larger than 4096 bytes
echo "TEST 2: Handling data larger than 4096 bytes"
./dbtest --port="$PORT" --set "key3" "$(cat oversized.txt)"

# Step 5: TEST 3 - Handling non-existant keys
echo "TEST 3: Handling non-existant keys"
./dbtest --port="$PORT" --get "key4"


# Step 6: TEST 4 - Concurrency test (8 threads, 1000 requests)
echo "TEST 4: Concurrency test"
./dbtest --port="$PORT" --threads=8 --count=1000

# Step 7: TEST 5 - Overload test
echo "TEST 4: Overload test"
./dbtest --port="$PORT" --overload


# Step 6: Wait for the server process to exit (it will exit after "quit").
wait $SERVER_PID

echo "ALL TESTS COMPLETE"
