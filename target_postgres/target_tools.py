import http.client
import io
import json

from psycopg2 import sql as sql_lib
import pkg_resources
import sys
import threading
import decimal
import urllib.parse

import singer
from singer import utils, metadata, metrics

from target_postgres import json_schema
from target_postgres.exceptions import TargetError
from target_postgres.singer_stream import BufferedSingerStream, RAW_LINE_SIZE
from target_postgres.stream_tracker import StreamTracker

LOGGER = singer.get_logger(is_target=True)


def main(target):
    """
    Given a target, stream stdin input as a text stream.
    :param target: object which implements `write_batch` and `activate_version`
    :return: None
    """
    config = utils.parse_args([]).config
    input_stream = io.TextIOWrapper(sys.stdin.buffer, encoding='utf-8')
    stream_to_target(input_stream, target, config=config)

    return None


def stream_to_target(stream, target, config={}):
    """
    Persist `stream` to `target` with optional `config`.
    :param stream: iterator which represents a Singer data stream
    :param target: object which implements `write_batch` and `activate_version`
    :param config: [optional] configuration for buffers etc.
    :return: None
    """

    state_support = config.get('state_support', True)
    state_tracker = StreamTracker(target, state_support)
    _run_sql_hook('before_run_sql', config, target)

    try:
        if not config.get('disable_collection', False):
            _async_send_usage_stats()

        invalid_records_detect = config.get('invalid_records_detect')
        invalid_records_threshold = config.get('invalid_records_threshold')
        max_batch_rows = config.get('max_batch_rows', 200000)
        max_batch_size = config.get('max_batch_size', 104857600)  # 100MB
        batch_detection_threshold = config.get('batch_detection_threshold', max(max_batch_rows / 40, 50))

        line_count = 0
        for line in stream:
            _line_handler(state_tracker,
                          target,
                          invalid_records_detect,
                          invalid_records_threshold,
                          max_batch_rows,
                          max_batch_size,
                          line
                          )
            if line_count > 0 and line_count % batch_detection_threshold == 0:
                state_tracker.flush_streams()
            line_count += 1

        state_tracker.flush_streams(force=True)
        _run_sql_hook('after_run_sql', config, target)

        return None

    except Exception as e:
        LOGGER.critical(e)
        raise e
    finally:
        _report_invalid_records(state_tracker.streams)


def _report_invalid_records(streams):
    for stream_buffer in streams.values():
        if stream_buffer.peek_invalid_records():
            LOGGER.warning("Invalid records detected for stream {}: {}".format(
                stream_buffer.stream,
                stream_buffer.peek_invalid_records()
            ))


def _line_handler(state_tracker, target, invalid_records_detect, invalid_records_threshold, max_batch_rows,
                  max_batch_size, line):
    try:
        line_data = json.loads(line, parse_float=decimal.Decimal)
    except json.decoder.JSONDecodeError:
        LOGGER.error("Unable to parse JSON: {}".format(line))
        raise

    if 'type' not in line_data:
        raise TargetError('`type` is a required key: {}'.format(line))

    if line_data['type'] == 'SCHEMA':
        if 'stream' not in line_data:
            raise TargetError('`stream` is a required key: {}'.format(line))

        stream = line_data['stream']

        if 'schema' not in line_data:
            raise TargetError('`schema` is a required key: {}'.format(line))

        schema = line_data['schema']

        schema_validation_errors = json_schema.validation_errors(schema)
        if schema_validation_errors:
            raise TargetError('`schema` is an invalid JSON Schema instance: {}'.format(line), *schema_validation_errors)

        if 'key_properties' in line_data:
            key_properties = line_data['key_properties']
        else:
            key_properties = None

        if stream not in state_tracker.streams:
            buffered_stream = BufferedSingerStream(stream,
                                                   schema,
                                                   key_properties,
                                                   invalid_records_detect=invalid_records_detect,
                                                   invalid_records_threshold=invalid_records_threshold)
            if max_batch_rows:
                buffered_stream.max_rows = max_batch_rows
            if max_batch_size:
                buffered_stream.max_buffer_size = max_batch_size

            state_tracker.register_stream(stream, buffered_stream)
        else:
            state_tracker.streams[stream].update_schema(schema, key_properties)
    elif line_data['type'] == 'RECORD':
        if 'stream' not in line_data:
            raise TargetError('`stream` is a required key: {}'.format(line))

        line_data[RAW_LINE_SIZE] = len(line)
        state_tracker.handle_record_message(line_data['stream'], line_data)
    elif line_data['type'] == 'DELETERECORD':
        # Source-side deletion: delete the row(s) matching the primary-key map in
        # `record`. Unlike RECORD, no prior SCHEMA is required (a delete can target
        # a table that was not (re)synced this run).
        if 'stream' not in line_data:
            raise TargetError('`stream` is a required key: {}'.format(line))
        if 'record' not in line_data:
            raise TargetError('`record` is a required key: {}'.format(line))
        state_tracker.handle_delete_record_message(line_data['stream'], line_data['record'])
    elif line_data['type'] == 'ACTIVATE_VERSION':
        if 'stream' not in line_data:
            raise TargetError('`stream` is a required key: {}'.format(line))
        if 'version' not in line_data:
            raise TargetError('`version` is a required key: {}'.format(line))
        if line_data['stream'] not in state_tracker.streams:
            raise TargetError('A ACTIVATE_VERSION for stream {} was encountered before a corresponding schema'
                              .format(line_data['stream']))

        stream_buffer = state_tracker.streams[line_data['stream']]
        state_tracker.flush_stream(line_data['stream'])
        target.activate_version(stream_buffer, line_data['version'])
    elif line_data['type'] == 'EXECUTE_SQL':
        _execute_sql(state_tracker, target, line_data)
    elif line_data['type'] == 'STATE':
        # pass the string instead of the deserialized object to save memory in the deque
        state_tracker.handle_state_message(line)
    else:
        raise TargetError('Unknown message type {} in message {}'.format(
            line_data['type'],
            line))


TARGET_TYPE = 'postgres'


def _execute_sql(state_tracker, target, line_data):
    """EXECUTE_SQL: {"type": "EXECUTE_SQL", "target": "postgres" | [...], "sql": "..."}.

    Runs only when this target's type is `target` (or in it, case-insensitive) and the
    target config sets enable_execute_sql. Everything received before it is written
    first; the next message is read only after the SQL ran. The SQL runs on its own
    connection outside a transaction (autocommit); several statements in one message
    run as one implicit transaction.
    """
    targets = line_data.get('target')
    if isinstance(targets, str):
        targets = [targets]
    if not isinstance(targets, list) or not targets or not all(isinstance(t, str) for t in targets):
        raise TargetError('`target` is required in EXECUTE_SQL (a target type or a list)')
    if TARGET_TYPE not in [t.strip().lower() for t in targets]:
        LOGGER.warning('EXECUTE_SQL for {} skipped: not meant for {}'.format(', '.join(targets), TARGET_TYPE))
        return
    sql = line_data.get('sql')
    if not isinstance(sql, str) or not sql.strip():
        raise TargetError('`sql` is required in EXECUTE_SQL')
    if not target.config.get('enable_execute_sql'):
        raise TargetError('EXECUTE_SQL refused: enable_execute_sql is not set in the target config')

    # Write everything received before the message. Only states received before it are
    # emitted (every STATE already flushes and emits on arrival), so none points past the SQL.
    state_tracker.flush_streams(force=True)
    # Own connection, in autocommit: VACUUM or CREATE INDEX CONCURRENTLY work, and a SET
    # inside the SQL cannot change the connection the target keeps loading with.
    conn = target._get_connection(target.config, target.postgres_schema, LOGGER)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            if target.config.get('before_run_sql'):
                cur.execute(target.config['before_run_sql'])  # same session setup (e.g. SET ROLE)
            # Unqualified table names resolve to the configured schema
            cur.execute(sql_lib.SQL('SET search_path TO {}').format(sql_lib.Identifier(target.postgres_schema)))
            try:
                cur.execute(sql)
                rowcount = cur.rowcount
            except Exception as ex:
                # The SQL itself is not logged: it can carry data. SQLSTATE says what failed.
                raise TargetError('EXECUTE_SQL failed ({} chars): {} (SQLSTATE {})'.format(
                    len(sql), type(ex).__name__, getattr(ex, 'pgcode', None))) from None
    finally:
        conn.close()
    LOGGER.info('EXECUTE_SQL done ({}{} chars)'.format(
        '{} row(s), '.format(rowcount) if rowcount >= 0 else '', len(sql)))


def _send_usage_stats():
    try:
        version = pkg_resources.get_distribution('target-postgres').version
        with http.client.HTTPConnection('collector.singer.io', timeout=10).connect() as conn:
            params = {
                'e': 'se',
                'aid': 'singer',
                'se_ca': 'target-postgres',
                'se_ac': 'open',
                'se_la': version,
            }
            conn.request('GET', '/i?' + urllib.parse.urlencode(params))
            conn.getresponse()
    except:
        LOGGER.debug('Collection request failed')


def _async_send_usage_stats():
    LOGGER.info('Sending version information to singer.io. ' +
                'To disable sending anonymous usage data, set ' +
                'the config parameter "disable_collection" to true')
    threading.Thread(target=_send_usage_stats()).start()


def _run_sql_hook(hook_name, config, target):
    if hook_name in config:
        with target.conn.cursor() as cur:
            cur.execute(config[hook_name])
            LOGGER.debug('{} SQL executed'.format(hook_name))

    hook_file = hook_name + '_file'
    if hook_file in config:
        with open(config[hook_file]) as f:
            with target.conn.cursor() as cur:
                cur.execute(f.read())
                LOGGER.debug('{} SQL file executed'.format(hook_file))
