#!/bin/bash

echo "Stopping Raft KV cluster..."
pkill -f "node.go --id" || pkill -f "./node"

echo "Cleaning up persist files..."
rm -f raft_*.json node*.log

echo "Done!"
