build:
	docker buildx build --platform linux/amd64 --load -t fleet-telemetry-consumer .

run:
	docker compose up --build

local:
	export AWS_ACCESS_KEY_ID="$${AWS_ACCESS_KEY_ID}"
	export AWS_BUCKET_HOST="$${AWS_BUCKET_HOST}"
	export AWS_BUCKET_NAME="$${AWS_BUCKET_NAME}"
	export AWS_BUCKET_PORT="80"
	export AWS_BUCKET_PROTOCOL="http"
	export AWS_BUCKET_REGION="us-east-1"
	export AWS_ENABLED="true"
	export AWS_SECRET_ACCESS_KEY="$${AWS_SECRET_ACCESS_KEY}"
	export KAFKA_AUTO_OFFSET_RESET="earliest"
	export KAFKA_BOOTSTRAP_SERVERS="$${KAFKA_BOOTSTRAP_SERVERS}"
	export KAFKA_GROUP_ID="fleet-telemetry-consumer"
	export KAFKA_TOPIC="tesla_V"
	export KAFKA_ENABLED="true"
	export LOAD_DAYS="1"
	export LOCAL_BASE_PATH="/data"
	export LOCAL_ENABLED="false"
	export POSTGRES_DBNAME="app"
	export POSTGRES_ENABLED="true"
	export POSTGRES_HOST="$${POSTGRES_HOST}"
	export POSTGRES_PASSWORD="$${POSTGRES_PASSWORD}"
	export POSTGRES_PORT="5432"
	export POSTGRES_SSLMODE="disable"
	export POSTGRES_USER="app"
	go run main.go