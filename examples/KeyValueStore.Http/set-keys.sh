#!/bin/bash

set -e

for i in {1..1000}; do
    keyId="$(( $i % 10))"
    keyName="key-$keyId"
    echo "setting key '$keyName' = $i"
    curl -XPUT "http://localhost:6121/v1.0/kv/$keyName" \
        -H'Accept:application/json' \
        -H'Content-Type:application/json' \
        -d '"'"value-$i"'"'
done
