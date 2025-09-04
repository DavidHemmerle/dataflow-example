# Apache Beam Data Pipeline for Analytics

This repository contains a data processing pipeline built with Apache Beam that processes web analytics events and sends them to both BigQuery and Google Analytics 4 (GA4). The pipeline ingests data from Pub/Sub, transforms it, and routes it to appropriate destinations.

## Project Structure

```
.
├── .env                  # Environment variables (not in source control)
├── .env_example          # Example environment variables template
├── pipeline.py           # Main Apache Beam pipeline code
├── config/               # Configuration files
│   └── bigquery_schema.json  # BigQuery table schema definition
├── example_inputs/       # Sample input data
│   └── input_example.json    # Example of the input message format
└── example_outputs/      # Sample output data
    ├── bigquery_output_example.json  # Example BigQuery record format
    └── ga4_output_example.json       # Example GA4 event format
```

## Features

- Reads events from Google Cloud Pub/Sub
- Processes analytics events in real-time
- Transforms data for two destinations:
  - BigQuery for data warehousing and analysis
  - Google Analytics 4 for real-time analytics
- Parses user agent information
- Determines traffic channels from referrers
- Aggregates events by user for more efficient GA4 ingestion

## Requirements

The pipeline requires the following Python packages, which are listed in [`requirements.txt`](requirements.txt ):
- apache-beam[gcp]
- user-agents
- requests
- referer-parser

## Setup

1. Copy [`.env_example`](.env_example ) to [`.env`](.env ) and fill in your configuration values:
   ```
   cp .env_example .env
   ```

2. Set up the required Google Cloud resources:
   - Pub/Sub subscription
   - BigQuery dataset and table (schema provided in config/bigquery_schema.json)
   - Google Analytics 4 property with Measurement Protocol API access

3. Install dependencies:
   ```
   pip install -r requirements.txt
   ```

## Running the Pipeline

To run the pipeline locally:

```bash
python pipeline.py \
  --input_subscription=$PUBSUB_SUBSCRIPTION_ID \
  --output_table=$BIGQUERY_DATASET_ID \
  --ga4_api_secret=$GA4_API_KEY \
  --ga4_measurement_id=$GA4_MEASUREMENT_ID \
  --runner=DirectRunner
```

To run the pipeline on Google Cloud Dataflow:

```bash
python pipeline.py \
  --input_subscription=$PUBSUB_SUBSCRIPTION_ID \
  --output_table=$BIGQUERY_DATASET_ID \
  --ga4_api_secret=$GA4_API_KEY \
  --ga4_measurement_id=$GA4_MEASUREMENT_ID \
  --runner=DataflowRunner \
  --project=$GCP_PROJECT_ID \
  --region=$GCP_REGION \
  --temp_location=$GS_BUCKET_NAME/temp \
  --staging_location=$GS_BUCKET_NAME/staging
```

## Input Data Format

The pipeline expects JSON messages in the format shown in [`example_inputs/input_example.json`](example_inputs/input_example.json ), which includes:
- Event details (name, trigger, entity, action)
- Timestamp information
- Page and source information
- User agent string

## License

This project is licensed under the Apache License 2.0 - see the [`LICENSE`](LICENSE )