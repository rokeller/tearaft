#!/bin/bash

BASE_DIR="$(dirname $0)"

rm -rf "$BASE_DIR/.testResults/temp"

dotnet test TeaSuite.Raft.slnx \
    --no-build \
    --coverlet \
    --results-directory "$BASE_DIR/.testResults/temp"

dotnet tool install --global dotnet-reportgenerator-globaltool

reportgenerator \
    -historydir:"$BASE_DIR/.coverage/history" \
    -reports:"$BASE_DIR/.testResults/temp/coverage.cobertura*.xml" \
    -targetdir:"$BASE_DIR/.coverage" \
    -reporttypes:'Html_Dark'
