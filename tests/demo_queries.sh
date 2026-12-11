#!/usr/bin/env bash
curl -s -X POST http://localhost:8000/ask -H 'Content-Type: application/json' -d '{"q":"What were the top 3 pickup zones by number of trips in January 2024?"}'
echo
curl -s -X POST http://localhost:8000/ask -H 'Content-Type: application/json' -d '{"q":"What was the average fare on 2024-01-15?"}'
echo
curl -s http://localhost:8000/health
echo
