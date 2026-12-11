#!/usr/bin/env bash
set -euo pipefail

if [[ -f .env ]]; then
	set -a
	source .env
	set +a
fi

mkdir -p data/raw
trip_url="${TRIP_DATA_URL:-https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet}"
zones_url="${ZONES_DATA_URL:-https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv}"
trip_tmp="data/raw/yellow_tripdata_2024-01.parquet.part"
zones_tmp="data/raw/taxi_zone_lookup.csv.part"
trap 'rm -f "$trip_tmp" "$zones_tmp"' EXIT

curl --fail --location --show-error --retry 3 --output "$trip_tmp" "$trip_url"
curl --fail --location --show-error --retry 3 --output "$zones_tmp" "$zones_url"
mv "$trip_tmp" data/raw/yellow_tripdata_2024-01.parquet
mv "$zones_tmp" data/raw/taxi_zone_lookup.csv
echo "Downloaded NYC Yellow Taxi January 2024 data and zone lookup."
