import argparse
import json
import logging

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions, GoogleCloudOptions, SetupOptions, WorkerOptions
from user_agents import parse
from zoneinfo import ZoneInfo
from datetime import datetime
from referer_parser import Referer

# Function to parse the input JSON message
class ParseMessage(beam.DoFn):
    def process(self, element):
        try:
            print(f"Processing element: {json.loads(element)}")
            yield json.loads(element)
        except Exception as e:
            logging.error(f"Failed to parse message: {e}")

# Function to transform the data for BigQuery
class TransformForBigQuery(beam.DoFn):
    def process(self, element):
        try:
            event_data = element.get('event', {})
            headers = element.get('headers', {})
            user_agent_string = headers.get('user-agent')

            user_agent = parse(user_agent_string)
            tz_europe = ZoneInfo('Europe/Berlin')

            # Convert UNIX MS timestamp to ISO format
            timestamp = event_data.get('timestamp')
            # Convert MS timestamp to ISO 8601 format

            if timestamp:
                timestamp = int(timestamp) / 1000  # Convert to seconds
                # timestamp = beam.utils.timestamp.Timestamp.of(timestamp)  # Convert to RFC 3339 format
                ## use datetime module to format timestamp
                timestamp = datetime.fromtimestamp(timestamp, tz=tz_europe)
            
            else:
                timestamp = None
            
            try:
                page_referrer = event_data.get('data', {}).get('referrer')
                if page_referrer:
                    referer = Referer(page_referrer)
                    traffic_channel = referer.medium
                else:
                    traffic_channel = 'direct'
            except KeyError:
                traffic_channel = 'direct'


            output = {
                'session_id': element.get('session_id'),
                'event_name': event_data.get('event'),
                'event_id': event_data.get('id'),
                'event_trigger': event_data.get('trigger'),
                'event_entity': event_data.get('entity'),
                'event_action': event_data.get('action'),
                'event_timestamp': timestamp,
                'event_timing': event_data.get('timing'),
                'event_group': event_data.get('group'),
                'event_count': event_data.get('count'),
                'domain': event_data.get('data', {}).get('domain'),
                'page_title': event_data.get('data', {}).get('title'),
                'page_referrer': page_referrer,
                'page_id': event_data.get('data', {}).get('id'),
                'source_type': event_data.get('source', {}).get('type'),
                'source_id': event_data.get('source', {}).get('id'),
                'source_previous_id': event_data.get('source', {}).get('previous_id'),
                'version_source': event_data.get('version', {}).get('source'),
                'version_tagging': event_data.get('version', {}).get('tagging'),
                'user_agent': user_agent_string,
                'device_family': user_agent.device.family,
                'os_family': user_agent.os.family,
                'browser_family': user_agent.browser.family,
                'traffic_channel': traffic_channel,
            }
            print(f"Transformed output for BigQuery: {output}")
            yield output
        except Exception as e:
            logging.error(f"Failed to transform for BigQuery: {e}")

# Function to transform the data for GA4
class TransformForGA4(beam.DoFn):
    def process(self, element):
        try:
            event_data = element.get('event', {})
            event_name = event_data.get('event', '').replace(' ', '_')

            output = {
                'client_id': event_data.get('id'),
                'user_id': event_data.get('id'),
                'timestamp_micros': int(event_data.get('timestamp', 0) * 1000),  # Convert to microseconds
                'non_personalized_ads': False,
                'events': [
                    {
                        'name': event_name,
                        'params': {
                            'page_title': event_data.get('data', {}).get('title'),
                            'page_location': event_data.get('source', {}).get('id'),
                            'page_referrer': event_data.get('data', {}).get('referrer'),
                            'engagement_time_msec': int(event_data.get('timing', 0) * 1000),
                            'host_name': event_data.get('data', {}).get('domain'),
                            'page_path': event_data.get('data', {}).get('id'),
                            'source_platform': event_data.get('source', {}).get('type'),
                            'count': event_data.get('count'),
                        }
                    }
                ],
                'user_properties': {
                    'user_group': {
                        'value': event_data.get('group')
                    },
                    'app_version': {
                        'value': event_data.get('version', {}).get('source')
                    }
                }
            }
            print(f"Transformed output for GA4: {output}")
            yield output
        except Exception as e:
            logging.error(f"Failed to transform for GA4: {e}")


# Function to send data to GA4 Measurement Protocol
class SendToGA4(beam.DoFn):
    def __init__(self, api_secret, measurement_id):
        self.api_secret = api_secret
        self.measurement_id = measurement_id

    def process(self, element):
        import requests

        try:
            url = f"https://region1.google-analytics.com/mp/collect?api_secret={self.api_secret}&measurement_id={self.measurement_id}"
            response = requests.post(url, json=element)
            if response.status_code != 200:
                logging.error(f"Failed to send to GA4. Status code: {response.status_code}, Response: {response.text}")
        except Exception as e:
            logging.error(f"Failed to send to GA4: {e}")

class GroupByUser(beam.DoFn):
    def process(self, element):
        yield (element['client_id'], element)

class CombineEvents(beam.CombineFn):
    def create_accumulator(self):
        return []

    def add_input(self, accumulator, input):
        accumulator.append(input)
        return accumulator

    def merge_accumulators(self, accumulators):
        merged = []
        for acc in accumulators:
            merged.extend(acc)
        return merged

    def extract_output(self, accumulator):
        return accumulator

class AggregateAndSendToGA4(beam.DoFn):
    def __init__(self, api_secret, measurement_id, batch_size=20, timeout=1):
        self.api_secret = api_secret
        self.measurement_id = measurement_id
        self.batch_size = batch_size
        self.timeout = timeout
        self.session = None
        
    def setup(self):
        # Initialize requests session once per worker
        import requests
        self.session = requests.Session()
        
    def teardown(self):
        # Clean up session when worker is done
        if self.session:
            self.session.close()
            
    def process(self, element):
        import requests
        from requests.adapters import HTTPAdapter
        from urllib3.util.retry import Retry
        
        if not self.session:
            # Create session if not created in setup
            self.session = requests.Session()
            # Configure retries
            retries = Retry(total=3, backoff_factor=0.5, status_forcelist=[429, 500, 502, 503, 504])
            self.session.mount('https://', HTTPAdapter(max_retries=retries))

        try:
            user_id, events = element
            if not events:
                return
                
            # Eliminate duplicate code and simplify logic
            if isinstance(events, list) and all(isinstance(sublist, dict) for sublist in events):
                combined_events = []
                for sublist in events:
                    event_list = sublist.get('events', [])
                    if event_list:
                        combined_events.extend(event_list)
            else:
                logging.error(f"Invalid structure for events: {events}")
                return
            
            # Skip if no events to send
            if not combined_events:
                return
                
            # Use the user properties from the first event
            user_properties = events[0].get('user_properties')

            # Construct the final payload
            output = {
                'client_id': user_id,
                'user_id': user_id,
                'non_personalized_ads': False,
                'events': combined_events,
                'user_properties': user_properties
            }

            # Only log summary information to reduce log volume
            logging.info(f"Sending GA4 payload with {len(combined_events)} events for user {user_id}")
            
            url = f"https://region1.google-analytics.com/mp/collect?api_secret={self.api_secret}&measurement_id={self.measurement_id}"
            response = self.session.post(url, json=output, timeout=self.timeout)
            
            # Check response status
            if response.status_code > 299:
                logging.error(f"GA4 API error: Status {response.status_code}, Response: {response.text}")
                
            # Return the status for monitoring
            yield {
                'user_id': user_id, 
                'events_count': len(combined_events),
                'status_code': response.status_code
            }
                
        except requests.exceptions.Timeout:
            logging.error(f"Timeout sending to GA4 for user {user_id}")
        except requests.exceptions.ConnectionError:
            logging.error(f"Connection error sending to GA4 for user {user_id}")
        except Exception as e:
            logging.error(f"Failed to send to GA4: {e}")


class WithUserId(beam.DoFn):
    def process(self, element):
        print(f"Processing element for user ID: {element}")
        yield (element['event']['id'], element)

class PrintElement(beam.DoFn):
    def process(self, element):
        print(f"Element: {element}")
        yield element

class AddSessionId(beam.DoFn):
    def process(self, element, window=beam.DoFn.WindowParam):
        # print(f"Adding session ID for element: {element}")
        session_id = int(window.start.to_utc_datetime().timestamp())
        user_id, events = element
        # print(f"Events for user {user_id} before adding session ID: {events}")
        events["event"]['session_id'] = session_id
        # print(f"Assigned session ID {session_id} to events for user {user_id}")
        yield events

def run(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument('--input_subscription', dest='input_subscription', required=True, help='Input Pub/Sub subscription')
    parser.add_argument('--output_table', dest='output_table', required=True, help='Output BigQuery table')
    parser.add_argument('--ga4_api_secret', dest='ga4_api_secret', required=True, help='GA4 API Secret')
    parser.add_argument('--ga4_measurement_id', dest='ga4_measurement_id', required=True, help='GA4 Measurement ID')
    known_args, pipeline_args = parser.parse_known_args(argv)

    pipeline_options = PipelineOptions(pipeline_args)

    pipeline_options.view_as(StandardOptions).streaming = True

    # add a region to the pipeline options
    pipeline_options.view_as(GoogleCloudOptions).region = 'europe-west1'
    pipeline_options.view_as(GoogleCloudOptions).job_name = 'dataflow-example-pipeline'

    # add the requirements file
    pipeline_options.view_as(SetupOptions).requirements_file = 'requirements.txt'

    worker_options = pipeline_options.view_as(WorkerOptions)
    worker_options.max_num_workers = 1
    worker_options.machine_type = "n1-standard-1"

    # Load the schema from a JSON file
    try:
        with open('config/bigquery_schema.json') as schema_file:
            bq_schema = json.load(schema_file)
    except Exception as e:
        logging.error(f"Failed to load BigQuery schema: {e}")
        return
    
    bq_schema_dict = {"fields": bq_schema}

    from apache_beam.transforms.window import Sessions, FixedWindows

    with beam.Pipeline(options=pipeline_options) as p:
        messages = (
            p
            | 'ReadFromPubSub' >> beam.io.ReadFromPubSub(subscription=known_args.input_subscription)
            | 'ParseMessage' >> beam.ParDo(ParseMessage())
            # | 'AddEventTimestamp' >> beam.Map(lambda elem: beam.window.TimestampedValue(elem, elem['event']['timestamp'] / 1000))
        )

        # BigQuery branch
        (
            messages
            # | 'WithUserId' >> beam.ParDo(WithUserId())
            # | 'WindowIntoSessions' >> beam.WindowInto(Sessions(30))
            # | 'GroupByUserForSession' >> beam.GroupByKey()
            # | 'GroupByUser' >> beam.ParDo(GroupByUser())
            # | 'PrintMessages' >> beam.ParDo(PrintElement())
            # | 'AddSessionId' >> beam.ParDo(AddSessionId())
            | 'WindowIntoFixedBQ' >> beam.WindowInto(FixedWindows(60))
            | 'TransformForBigQuery' >> beam.ParDo(TransformForBigQuery())
            | 'WriteToBigQuery' >> beam.io.WriteToBigQuery(
                known_args.output_table,
                schema=bq_schema_dict,
                method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
                triggering_frequency=60,  # Trigger every 60 seconds
                batch_size=5000,  # Adjust batch size as needed
                with_auto_sharding=True,
            )
        )

        # GA4 branch
        (
            messages
            | 'WindowIntoFixedGA4' >> beam.WindowInto(FixedWindows(15))
            | 'TransformForGA4' >> beam.ParDo(TransformForGA4())
            | 'GroupByUser' >> beam.ParDo(GroupByUser())
            | 'CombineEvents' >> beam.CombinePerKey(CombineEvents())
            | 'AggregateAndSendToGA4' >> beam.ParDo(AggregateAndSendToGA4(known_args.ga4_api_secret, known_args.ga4_measurement_id))
        )

if __name__ == '__main__':
    logging.getLogger().setLevel(logging.INFO)
    run()
