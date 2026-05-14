#!/bin/bash

echo "Starting Raft KV cluster..."

echo "Starting node 1 on :8001"
go run node.go --id 1 --addr :8001 --peers :8002,:8003 > node1.log 2>&1 &
PID1=$!

sleep 1

echo "Starting node 2 on :8002"
go run node.go --id 2 --addr :8002 --peers :8001,:8003 > node2.log 2>&1 &
PID2=$!

sleep 1

echo "Starting node 3 on :8003"
go run node.go --id 3 --addr :8003 --peers :8001,:8002 > node3.log 2>&1 &
PID3=$!

echo ""
echo "Cluster started! PIDs: $PID1, $PID2, $PID3"
echo ""
echo "Wait for leader election (3 seconds)..."
sleep 3

echo ""
echo "Checking node status:"
echo "Node 1 (:8001):"
curl -s http://localhost:8001/status | python3 -m json.tool 2>/dev/null || curl -s http://localhost:8001/status
echo ""
echo "Node 2 (:8002):"
curl -s http://localhost:8002/status | python3 -m json.tool 2>/dev/null || curl -s http://localhost:8002/status
echo ""
echo "Node 3 (:8003):"
curl -s http://localhost:8003/status | python3 -m json.tool 2>/dev/null || curl -s http://localhost:8003/status

echo ""
echo "Test commands:"
echo "  SET: curl -X POST -d '{\"value\":\"hello\"}' http://localhost:8001/kv/testkey"
echo "  GET: curl http://localhost:8002/kv/testkey"
echo "  DELETE: curl -X DELETE http://localhost:8001/kv/testkey"
echo "  STATUS: curl http://localhost:8001/status"
echo ""
echo "To stop: kill $PID1 $PID2 $PID3"
