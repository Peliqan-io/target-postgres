from copy import deepcopy
import csv
from functools import lru_cache
import io
import json
import logging
import os
import re
import time
import uuid

import psycopg2
import regex

import arrow
from psycopg2 import sql
from psycopg2.extras import LoggingConnection, LoggingCursor

from target_postgres import json_schema, singer
from target_postgres.exceptions import PostgresError
from target_postgres.sql_base import (
    PIPELINE_RUN_ID_ENV_VAR,
    PQ_RUN_ID_KEY,
    SEPARATOR,
    TEMP_TABLE_MARKER,
    SQLInterface,
)


RESERVED_NULL_DEFAULT = 'NULL'
MAX_RETRY_COUNT = 5
RETRY_INTERVAL = 120 # seconds
@lru_cache(maxsize=128)
def _format_datetime(value):
    """
    Format a datetime value. This is only called from the
    PostgresTarget.serialize_table_record_datetime_value
    but this non-method version allows caching
    """
    return arrow.get(value).format('YYYY-MM-DD HH:mm:ss.SSSSZZ')


@lru_cache(maxsize=128)
def _format_date(value):
    """
    Format a date value. This is only called from the
    PostgresTarget.serialize_table_record_date_value
    but this non-method version allows caching
    """
    return arrow.get(value).format('YYYY-MM-DD')


def _update_schema_0_to_1(table_metadata, table_schema):
    """
    Given a `table_schema` of version 0, update it to version 1.
    
    :param table_metadata: Table Metadata
    :param table_schema: TABLE_SCHEMA
    :return: Table Metadata
    """

    for field, property in table_schema['schema']['properties'].items():
        if json_schema.is_datetime(property):
            table_metadata['mappings'][field]['format'] = json_schema.DATE_TIME_FORMAT
        elif json_schema.is_date(property):
            table_metadata['mappings'][field]['format'] = json_schema.DATE_FORMAT

    table_metadata['schema_version'] = 1

    return table_metadata


def _update_schema_1_to_2(table_metadata, table_path):
    """
    Given a `table_metadata` of version 1, update it to version 2.
    
    :param table_metadata: Table Metadata
    :param table_path: [String, ...]
    :return: Table Metadata
    """

    table_metadata['path'] = tuple(table_path)
    table_metadata['schema_version'] = 2

    table_metadata.pop('table_mappings', None)

    return table_metadata


class _MillisLoggingCursor(LoggingCursor):
    """
    An implementation of LoggingCursor which tracks duration of queries.
    """

    def execute(self, query, vars=None):
        self.timestamp = time.monotonic()
        return super(_MillisLoggingCursor, self).execute(query, vars)

    def callproc(self, procname, vars=None):
        self.timestamp = time.monotonic()
        return super(_MillisLoggingCursor, self).callproc(procname, vars)


class MillisLoggingConnection(LoggingConnection):
    """
    An implementation of LoggingConnection which tracks duration of queries.
    """

    def filter(self, msg, curs):
        return "MillisLoggingConnection: {} millis spent executing: {}".format(
            int((time.monotonic() - curs.timestamp) * 1000),
            msg
        )

    def cursor(self, *args, **kwargs):
        kwargs.setdefault('cursor_factory', _MillisLoggingCursor)
        return LoggingConnection.cursor(self, *args, **kwargs)


class TransformStream:
    def __init__(self, fun):
        self.fun = fun

    def read(self, *args, **kwargs):
        return self.fun()


class PostgresTarget(SQLInterface):
    ## NAMEDATALEN _defaults_ to 64 in PostgreSQL. The maxmimum length for an identifier is
    ## NAMEDATALEN - 1.
    # TODO: Figure out way to `SELECT` value from commands
    IDENTIFIER_FIELD_LENGTH = 63

    ## Max number of DELETERECORD rows deleted per DELETE statement (per stream).
    DELETE_BATCH_SIZE = 1000

    def __init__(self, config, *args,
        postgres_schema='public',
        logging_level=None,
        persist_empty_tables=False,
        add_upsert_indexes=True,
        **kwargs):

        self.config = config

        if logging_level:
            level = logging.getLevelName(logging_level)
            self.LOGGER.setLevel(level)

        connection = self._get_connection(config, postgres_schema, self.LOGGER)

        self.conn = connection
        self.postgres_schema = postgres_schema
        self.persist_empty_tables = persist_empty_tables
        self.add_upsert_indexes = add_upsert_indexes

        if self.persist_empty_tables:
            self.LOGGER.debug('PostgresTarget is persisting empty tables')

        with self.conn.cursor() as cur:
            self._update_schemas_0_to_1(cur)
            self._update_schemas_1_to_2(cur)

    def _update_schemas_0_to_1(self, cur):
        """
        Given a Cursor for a Postgres Connection, upgrade table schemas at version 0 to version 1.
        
        :param cur: Cursor
        :return: None
        """

        cur.execute(sql.SQL('''
            SELECT c.relname, obj_description(c.oid, 'pg_class')
            FROM pg_namespace AS n
                INNER JOIN pg_class AS c ON n.oid = c.relnamespace
            WHERE n.nspname = {};
        ''').format(sql.Literal(self.postgres_schema)))

        for mapped_name, raw_json in cur.fetchall():
            metadata = None
            if raw_json:
                try:
                    metadata = json.loads(raw_json)
                except:
                    pass

            # A co-existing table's comment may be valid JSON but not our object
            # (e.g. a JSON array / scalar, or a user comment). Guard the .get so
            # discovery/migration never crashes on a foreign comment.
            if isinstance(metadata, dict) and metadata.get('schema_version', 0) == 0:
                self.LOGGER.info('Migrating `{}` from schema_version 0 to 1'.format(mapped_name))

                table_schema = self.__get_table_schema(cur, mapped_name)
                version_1_metadata = _update_schema_0_to_1(metadata, table_schema)
                self._set_table_metadata(cur, mapped_name, version_1_metadata)

    def _get_connection(self, config=None, postgres_schema=None, logger=None):
        if not config:
            config = self.config

        if not postgres_schema:
            postgres_schema = self.postgres_schema

        if not logger:
            logger = self.LOGGER

        retry_counter = MAX_RETRY_COUNT
        while retry_counter >= 0:
            try:
                connection = psycopg2.connect(
                    connection_factory=MillisLoggingConnection,
                    host=config.get('postgres_host', 'localhost'),
                    port=config.get('postgres_port', 5432),
                    dbname=config.get('postgres_database'),
                    user=config.get('postgres_username'),
                    password=config.get('postgres_password'),
                    sslmode=config.get('postgres_sslmode'),
                    sslcert=config.get('postgres_sslcert'),
                    sslkey=config.get('postgres_sslkey'),
                    sslrootcert=config.get('postgres_sslrootcert'),
                    sslcrl=config.get('postgres_sslcrl'),
                    application_name=config.get('application_name', 'target-postgres'),
                    # Keep alive the idle connection indefinitely ( Some taps are bit slow, which causes the idle time )
                    keepalives=1,
                    keepalives_idle=30,
                    keepalives_interval=10,
                    keepalives_count=5
                )

                self.LOGGER.info(
                    'PostgresTarget created with established connection: `{}`, PostgreSQL schema: `{}`'.format(
                        connection.dsn,
                        postgres_schema
                    )
                )

                try:
                    connection.initialize(logger)
                    self.LOGGER.debug('PostgresTarget set to log all queries.')
                except AttributeError:
                    self.LOGGER.debug('PostgresTarget disabling logging all queries.')

                connection.rollback()
                return connection

            except Exception:
                if retry_counter <= 0:
                    break

                self.LOGGER.exception('Failed to connect to Postgres. Retrying in {} seconds... Attempt({})'.format(RETRY_INTERVAL, MAX_RETRY_COUNT - retry_counter + 1))
                time.sleep(RETRY_INTERVAL)

                retry_counter -= 1


        raise PostgresError('Failed to connect to Postgres after {} retries. Exiting...'.format(MAX_RETRY_COUNT))

    def _update_schemas_1_to_2(self, cur):
        """
        Given a Cursor for a Postgres Connection, upgrade table schemas at version 1 to version 2.
        
        :param cur: Cursor
        :return: None
        """
        cur.execute(sql.SQL('''
            SELECT c.relname, obj_description(c.oid, 'pg_class')
            FROM pg_namespace AS n
                INNER JOIN pg_class AS c ON n.oid = c.relnamespace
            WHERE n.nspname = {};
        ''').format(sql.Literal(self.postgres_schema)))

        for mapped_name, raw_json in cur.fetchall():
            metadata = None
            if raw_json:
                try:
                    metadata = json.loads(raw_json)
                except:
                    pass

            # Guard against a foreign / non-object comment (e.g. a JSON array or a
            # user's plain-text comment) on a co-existing table in the same schema.
            if isinstance(metadata, dict) and metadata.get('schema_version', 0) == 1 and metadata.get('table_mappings'):
                self.LOGGER.info('Migrating root_table `{}` children from schema_version 1 to 2'.format(mapped_name))

                table_path = tuple()

                for mapping in metadata.get('table_mappings'):
                    table_name = mapping['to']
                    table_path = mapping['from']
                    table_metadata = self._get_table_metadata(cur, table_name)

                    self.LOGGER.info('Migrating `{}` (`{}`) from schema_version 1 to 2'.format(table_path, table_name))

                    version_2_metadata = _update_schema_1_to_2(table_metadata, table_path)
                    self._set_table_metadata(cur, table_name, version_2_metadata)

                root_version_2_metadata = _update_schema_1_to_2(metadata, table_path[0:1])
                self._set_table_metadata(cur, mapped_name, root_version_2_metadata)

    def _fetch_direct_dependencies(self, cur, table_schema, stream_table, depth=0, visited=None, ordered_deps=None):
        """ Recursively fetch all views that depend on the given table or view """
        if depth > 20:
            raise PostgresError(f"Maximum view dependency depth exceeded for {table_schema}.{stream_table}")
        
        if visited is None:
            visited = set()
        if ordered_deps is None:
            ordered_deps = []

        dep_object = (table_schema, stream_table)
        if dep_object in visited:
            return ordered_deps
        
        visited.add(dep_object)
        
        self.LOGGER.info(f"Fetching direct dependencies for {table_schema}.{stream_table} at depth {depth}")

        table_view_identifier = f'"{table_schema}"."{stream_table}"'
        
        query = sql.SQL('''
                        WITH target AS ( SELECT to_regclass({table_view_identifier}) AS oid )
                        SELECT 
                            dep_view_ns.nspname AS schema_name,
                            dep_view.relname   AS view_name,
                            dep_view.relkind   AS view_type,
                            owner.rolname      AS view_owner,
                            pg_get_viewdef(dep_view.oid) AS view_definition,
                            COALESCE(
                                (
                                    SELECT v.check_option
                                    FROM information_schema.views v
                                    WHERE v.table_schema = dep_view_ns.nspname
                                    AND v.table_name = dep_view.relname
                                ),
                                'NONE'
                            ) AS check_option
                        FROM pg_depend d
                        JOIN target t
                        ON d.refobjid = t.oid
                        JOIN pg_rewrite r
                        ON d.classid = 'pg_rewrite'::regclass
                        AND d.objid = r.oid
                        JOIN pg_class dep_view
                        ON r.ev_class = dep_view.oid
                        JOIN pg_namespace dep_view_ns
                        ON dep_view.relnamespace = dep_view_ns.oid
                        JOIN pg_roles owner
                        ON dep_view.relowner = owner.oid
                        WHERE dep_view.relkind IN ('v', 'm')
                        AND NOT ( dep_view.relname = {stream_table} AND dep_view_ns.nspname = {table_schema} )
                        GROUP BY 
                            dep_view.relname, 
                            dep_view_ns.nspname, 
                            dep_view.relkind, 
                            owner.rolname, 
                            dep_view.oid
                        ;
                    ''').format(
                        table_view_identifier=sql.Literal(table_view_identifier),
                        stream_table=sql.Literal(stream_table),
                        table_schema=sql.Literal(table_schema),
                    )

        cur.execute(query)

        records = cur.fetchall()
        col = cur.description
        data = []
        for record in records:
            i = 0
            metadata = {}
            for cell in record:
                metadata[col[i].name] = cell
                i += 1

            data.append(metadata)

        self.LOGGER.info(f"Dependent views found: {data}")

        for view in data:
            schema_name = view['schema_name']
            view_name = view['view_name']

            ordered_deps = self._fetch_direct_dependencies(cur, schema_name, view_name, depth + 1, visited, ordered_deps)

            add_view_flag = True
            for dep in ordered_deps:
                # Add dependency only once into the dependency list
                if (schema_name, view_name) == (dep['schema_name'], dep['view_name']):
                    add_view_flag = False
                    break
            
            if add_view_flag:
                ordered_deps.append(view)

        return ordered_deps

    def metrics_tags(self):
        return {'database': self.conn.get_dsn_parameters().get('dbname', None),
                'schema': self.postgres_schema}

    def setup_table_mapping_cache(self, cur):
        self.table_mapping_cache = {}

        cur.execute(sql.SQL('''
            SELECT c.relname, obj_description(c.oid, 'pg_class')
            FROM pg_namespace AS n
                INNER JOIN pg_class AS c ON n.oid = c.relnamespace
            WHERE n.nspname = {};
        ''').format(sql.Literal(self.postgres_schema)))

        for mapped_name, raw_json in cur.fetchall():
            table_path = None
            if raw_json:
                # The comment on a co-existing table in the same schema is not
                # guaranteed to be our JSON metadata -- a user may comment their
                # own tables, or a managed DW may hold foreign tables. A non-JSON
                # (or non-object) comment must be skipped, not raise, or it would
                # break discovery and every load into this schema.
                try:
                    metadata = json.loads(raw_json)
                except (ValueError, TypeError):
                    metadata = None
                if isinstance(metadata, dict):
                    table_path = metadata.get('path', None)
            self.LOGGER.debug("Mapping: {} to {}".format(mapped_name, table_path))
            if table_path:
                self.table_mapping_cache[tuple(table_path)] = mapped_name


    def write_batch(self, stream_buffer):
        if not self.persist_empty_tables and stream_buffer.count == 0:
            return None

        retry_counter = MAX_RETRY_COUNT
        exception = None
        while retry_counter >= 0:
            try:
                with self.conn.cursor() as cur:
                    try:
                        cur.execute('BEGIN;')

                        self.setup_table_mapping_cache(cur)

                        root_table_name = self.add_table_mapping_helper((stream_buffer.stream,), self.table_mapping_cache)['to']
                        current_table_schema = self.get_table_schema(cur, root_table_name)

                        current_table_version = None

                        if current_table_schema:
                            current_table_version = current_table_schema.get('version', None)

                            if set(stream_buffer.key_properties) \
                                    != set(current_table_schema.get('key_properties')):
                                raise PostgresError(
                                    '`key_properties` change detected. Existing values are: {}. Streamed values are: {}'.format(
                                        current_table_schema.get('key_properties'),
                                        stream_buffer.key_properties
                                    ))

                            for key_property in stream_buffer.key_properties:
                                canonicalized_key, remote_column_schema = self.fetch_column_from_path((key_property,),
                                                                                                      current_table_schema)
                                if self.json_schema_to_sql_type(remote_column_schema) \
                                        != self.json_schema_to_sql_type(stream_buffer.schema['properties'][key_property]):
                                    raise PostgresError(
                                        ('`key_properties` type change detected for "{}". ' +
                                         'Existing values are: {}. ' +
                                         'Streamed values are: {}, {}, {}').format(
                                            key_property,
                                            json_schema.get_type(current_table_schema['schema']['properties'][key_property]),
                                            json_schema.get_type(stream_buffer.schema['properties'][key_property]),
                                            self.json_schema_to_sql_type(
                                                current_table_schema['schema']['properties'][key_property]),
                                            self.json_schema_to_sql_type(stream_buffer.schema['properties'][key_property])
                                        ))

                        target_table_version = current_table_version or stream_buffer.max_version

                        self.LOGGER.info('Stream {} ({}) with max_version {} targetting {}'.format(
                            stream_buffer.stream,
                            root_table_name,
                            stream_buffer.max_version,
                            target_table_version
                        ))

                        root_table_name = stream_buffer.stream
                        if current_table_version is not None and \
                                stream_buffer.max_version is not None:
                            if stream_buffer.max_version < current_table_version:
                                self.LOGGER.warning('{} - Records from an earlier table version detected.'
                                                    .format(stream_buffer.stream))
                                self.conn.rollback()
                                return None

                        # Stage when this run's version is newer than the live table's, or when
                        # the live table exists but has no version (loaded INCREMENTAL /
                        # non-versioned) and this run's records are versioned (remove-deleted-rows
                        # run). Without the second case versioned records merge into the live
                        # table and ACTIVATE_VERSION removes nothing. A table that does not exist
                        # yet is still written directly: activate_version() cannot swap it in.
                        if stream_buffer.max_version is not None and (
                                (current_table_version is not None
                                 and stream_buffer.max_version > current_table_version)
                                or (current_table_schema and current_table_version is None)):
                            # Write the new full-table version into a marked staging table
                            # (pqtemp__<stream>__<version>). activate_version() renames it onto
                            # the clean stream name, so the published table is never marked. The
                            # marker keeps the in-flight staging table out of schema discovery.
                            root_table_name = TEMP_TABLE_MARKER + root_table_name + SEPARATOR + str(stream_buffer.max_version)
                            target_table_version = stream_buffer.max_version

                        self.LOGGER.info('Root table name {}'.format(root_table_name))

                        written_batches_details = self.write_batch_helper(cur,
                                                                          root_table_name,
                                                                          stream_buffer.schema,
                                                                          stream_buffer.key_properties,
                                                                          stream_buffer.get_batch(),
                                                                          {'version': target_table_version})

                        self.conn.commit()

                        return written_batches_details
                    except Exception as ex:
                        message = 'Exception writing records'
                        self.LOGGER.exception(message)
                        self.conn.rollback()
                        raise PostgresError(message, ex)
            except Exception as ex:
                if (
                        'connection already closed' not in str(ex) and
                        'cursor already closed' not in str(ex) and
                        'connection has been closed unexpectedly' not in str(ex)
                ):
                    raise

                exception = ex
                if retry_counter <= 0:
                    break

                self.LOGGER.warning('Connection error: {}. Attempting to reconnect'.format(ex))
                try:
                    # make sure old connection is actually closed
                    self.conn.close()
                except Exception:
                    pass

                self.conn = self._get_connection()
                self.LOGGER.info('Re-processing batch Attempt({})'.format(MAX_RETRY_COUNT - retry_counter + 1))
                retry_counter -= 1


        raise PostgresError(f"Retry limit exceeded while writing batch to Postgres error={exception}. Exiting...")

    def delete_records(self, stream_name, records):
        """Delete rows from a stream's table by primary key.

        Used to propagate source-side deletions (Singer DELETERECORD messages) to
        the target. Each item in `records` is a dict of {pk_column: value, ...};
        all key/value pairs are matched, so composite primary keys are supported.
        Keys are canonicalized to physical column names the same way the write
        path canonicalizes columns, so source-cased keys (e.g. `ID`) match the
        stored column (`id`).

        A delete that cannot be *applied* is best-effort and skipped (returns 0):
        a missing table, a primary-key column absent from the table, or a key that
        matches no rows -- the row may already be gone. Transient connection loss
        is retried (reconnect + replay) up to MAX_RETRY_COUNT, mirroring
        write_batch; any other execution failure, or exhausted retries, is raised
        so the caller does not advance the delete bookmark past a deletion that was
        never actually applied.

        :param stream_name: the stream (table) to delete from
        :param records: list of dicts mapping primary-key column name -> value
        :return: number of rows deleted
        """
        if not records:
            return 0

        # Mirror write_batch's connection-retry loop: a transient connection loss
        # is retried (reconnect + replay) up to MAX_RETRY_COUNT; any other failure
        # is raised. A delete that simply cannot be applied (missing table/column,
        # no matching rows) is still a best-effort skip (return 0) -- the row may
        # already be gone -- but a real execution failure must never be swallowed,
        # or the delete bookmark would advance past a deletion that never landed.
        retry_counter = MAX_RETRY_COUNT
        exception = None
        while retry_counter >= 0:
            try:
                with self.conn.cursor() as cur:
                    try:
                        cur.execute('BEGIN;')

                        self.setup_table_mapping_cache(cur)
                        root_table_name = self.add_table_mapping_helper(
                            (stream_name,), self.table_mapping_cache
                        )['to']
                        current_table_schema = self.get_table_schema(cur, root_table_name)

                        if not current_table_schema:
                            self.LOGGER.warning(
                                'delete_records: table for stream `{}` does not exist; '
                                'skipping {} delete(s)'.format(stream_name, len(records))
                            )
                            self.conn.rollback()
                            return 0

                        existing_columns = set(current_table_schema['schema']['properties'].keys())

                        # Delete keys arrive as the source field names, but the write
                        # path stores them under canonicalized physical column names
                        # (lower-cased, invalid chars -> `_`; see canonicalize_identifier).
                        # Canonicalize the delete keys the same way so e.g. a connector
                        # emitting `ID` matches the physical `id` column instead of
                        # silently no-op'ing (and then advancing the delete bookmark).
                        raw_pk_columns = list(records[0].keys())
                        pk_columns = [self.canonicalize_identifier(c) for c in raw_pk_columns]
                        missing = [c for c in pk_columns if c not in existing_columns]
                        if not pk_columns or missing:
                            self.LOGGER.warning(
                                'delete_records: primary-key column(s) {} (canonicalized '
                                'from {}) not found in table `{}`; skipping {} delete(s)'.format(
                                    missing or pk_columns, raw_pk_columns, root_table_name, len(records)
                                )
                            )
                            self.conn.rollback()
                            return 0

                        full_table = sql.SQL('{}.{}').format(
                            sql.Identifier(self.postgres_schema),
                            sql.Identifier(root_table_name),
                        )
                        columns_sql = sql.SQL(', ').join(sql.Identifier(c) for c in pk_columns)

                        # Batch the deletes: DELETE ... WHERE (pk1, pk2) IN ((..),(..),...)
                        deleted_total = 0
                        for start in range(0, len(records), self.DELETE_BATCH_SIZE):
                            batch = records[start:start + self.DELETE_BATCH_SIZE]
                            row_placeholders = sql.SQL(', ').join(
                                sql.SQL('({})').format(
                                    sql.SQL(', ').join(sql.Placeholder() for _ in pk_columns)
                                )
                                for _ in batch
                            )
                            delete_stmt = sql.SQL(
                                'DELETE FROM {table} WHERE ({columns}) IN ({rows})'
                            ).format(table=full_table, columns=columns_sql, rows=row_placeholders)
                            # WHERE columns use canonical names (pk_columns); the values
                            # are read from each record by its raw (source) key.
                            params = [record[c] for record in batch for c in raw_pk_columns]
                            cur.execute(delete_stmt, params)
                            deleted_total += cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0

                        self.conn.commit()
                        self.LOGGER.info(
                            'delete_records: deleted {} row(s) from `{}` ({} delete(s) requested)'.format(
                                deleted_total, root_table_name, len(records)
                            )
                        )
                        return deleted_total
                    except Exception as ex:
                        # The DELETE itself failed (this is not a deterministic skip,
                        # those return above). Roll back and re-raise so the retry
                        # layer below can reconnect on transient loss or surface the
                        # error -- a genuine failure must never be swallowed.
                        message = 'Exception deleting records'
                        self.LOGGER.exception(message)
                        self.conn.rollback()
                        raise PostgresError(message, ex)
            except Exception as ex:
                if (
                        'connection already closed' not in str(ex) and
                        'cursor already closed' not in str(ex) and
                        'connection has been closed unexpectedly' not in str(ex)
                ):
                    raise

                exception = ex
                if retry_counter <= 0:
                    break

                self.LOGGER.warning('Connection error: {}. Attempting to reconnect'.format(ex))
                try:
                    # make sure old connection is actually closed
                    self.conn.close()
                except Exception:
                    pass

                self.conn = self._get_connection()
                self.LOGGER.info('Re-processing delete batch Attempt({})'.format(MAX_RETRY_COUNT - retry_counter + 1))
                retry_counter -= 1

        raise PostgresError(f"Retry limit exceeded while deleting records from Postgres error={exception}. Exiting...")

    def activate_version(self, stream_buffer, version):
        with self.conn.cursor() as cur:
            try:
                cur.execute('BEGIN;')

                self.setup_table_mapping_cache(cur)
                root_table_name = self.add_table_mapping(cur, (stream_buffer.stream,), {})
                current_table_schema = self.get_table_schema(cur, root_table_name)

                if not current_table_schema:
                    self.LOGGER.error('{} - Table for stream does not exist'.format(
                        stream_buffer.stream))
                elif current_table_schema.get('version') is not None and current_table_schema.get('version') >= version:
                    self.LOGGER.warning('{} - Table version {} already active'.format(
                        stream_buffer.stream,
                        version))
                else:
                    # EXACT-SET SWAP
                    # --------------
                    # write_batch() created the staging tables under table_mapping_cache
                    # paths of the form (versioned_root, *subpath), where
                    #   versioned_root = pqtemp__<stream>__<version>   (untruncated)
                    # and the live tables they replace live under the paths
                    #   (root_table_name, *subpath).
                    # The cache maps every such path to its REAL physical name --
                    # truncation and the `__1/__2` collision suffix already applied -- so
                    # we can pair staging -> live exactly by path.
                    #
                    # This replaces the previous `SELECT ... WHERE tablename LIKE
                    # '<versioned_root[:63]>%'` scan. That scan truncated the search
                    # prefix to 63 chars, so for a long stream name it could (a) match
                    # orphaned/collided staging tables left by an earlier run and (b)
                    # rebuild the live name by slicing the physical string
                    # (root_table_name + tail), yielding a name that does not exist and
                    # crashing in _get_table_metadata(). Pairing by path never slices a
                    # physical name and only ever touches this run's staging tables.
                    #
                    # NB: build the match key from the RAW stream name, NOT the
                    # canonicalized root_table_name. write_batch() records the staging
                    # path from stream_buffer.stream verbatim (path element
                    # `pqtemp__<stream>__<version>`), and the live tables record their
                    # path from the same raw stream name. root_table_name is the
                    # canonicalized *physical* name (e.g. `C@ts` -> `c_ts`); using it
                    # here would miss the staging tables for any stream whose name is
                    # not already canonical (uppercase / special chars) -> silent
                    # no-swap (stale live data). The physical name may also be
                    # truncated, but the path key is the full untruncated tuple.
                    raw_root = stream_buffer.stream
                    versioned_root_table = TEMP_TABLE_MARKER + raw_root + SEPARATOR + str(version)

                    def collect_staging_paths():
                        return [
                            path for path in self.table_mapping_cache
                            if path and path[0] == versioned_root_table
                        ]

                    staging_paths = collect_staging_paths()

                    # No staging tables for this version. For a table that is ALREADY
                    # versioned this means the stream produced no records this run -- a
                    # genuine empty response -- so build the (empty) versioned staging
                    # tables from the current schema (root + nested) with the same
                    # write_batch_helper the normal path uses, then re-collect them so
                    # the swap loop below still clears the live tables. This is the fix
                    # for FULL_TABLE never clearing on an empty response (e.g. Saltedge
                    # `transactions_pending`).
                    #
                    # Restricted to tables that already have an active version: if the
                    # table has NO version the stream was previously non-versioned (e.g.
                    # INCREMENTAL) and this run's records went straight into the live
                    # table -- so "no staging table" does NOT mean "empty", and clearing
                    # would wipe freshly-loaded data. There we do nothing (the loop
                    # iterates an empty list), exactly as before.
                    if not staging_paths and current_table_schema.get('version') is not None:
                        self.write_batch_helper(
                            cur,
                            versioned_root_table,
                            stream_buffer.schema,
                            stream_buffer.key_properties,
                            [],
                            {'version': version})
                        staging_paths = collect_staging_paths()

                    for staging_path in staging_paths:
                        versioned_table_name = self.table_mapping_cache[staging_path]

                        # Pair staging -> live by PATH (swap the versioned root back to
                        # the clean root); never reconstruct the live name by slicing
                        # the physical string. The live name is read straight from the
                        # cache. A staging subtable with no live counterpart yet (a
                        # nested array new on this version) has no cache entry, so we
                        # register its name and rename onto it directly -- there is no
                        # old live table to swap out or drop.
                        #
                        # The live path is keyed on the RAW stream name (raw_root), the
                        # same way write_batch() recorded both the live and staging
                        # paths -- not the canonicalized root_table_name -- so streams
                        # with non-canonical names (uppercase / special chars) still
                        # pair to their live table instead of missing it.
                        table_path = (raw_root,) + staging_path[1:]
                        table_name = self.table_mapping_cache.get(table_path)
                        live_exists = table_name is not None
                        if not live_exists:
                            table_name = self.add_table_mapping(cur, table_path, {})

                        old_table_name = table_name + SEPARATOR + 'old'
                        if len(old_table_name) > self.IDENTIFIER_FIELD_LENGTH:
                            unique_suffix = self.canonicalize_identifier(str(uuid.uuid4()) + SEPARATOR + 'old')
                            old_table_name = table_name[:self.IDENTIFIER_FIELD_LENGTH - len(unique_suffix)]
                            old_table_name += unique_suffix

                        
                        
                        data = self._fetch_direct_dependencies(cur, self.postgres_schema, table_name)

                        # drop all dependent views
                        for view_data in data:
                            self.LOGGER.info(
                                f"Dropping dependent view \"{view_data['schema_name']}\".\"{view_data['view_name']}\" "
                                f"with metadata:\n"
                                f"{view_data}"
                            )

                            if view_data['view_type'] == 'v':
                                object_type = 'VIEW'

                            elif view_data['view_type'] == 'm':
                                object_type = 'MATERIALIZED VIEW'

                            schema_name = view_data['schema_name']
                            view_name = view_data['view_name']
                            cur.execute(sql.SQL('''DROP {object_type} IF EXISTS {schema_name}.{view_name}''').format(
                                object_type=sql.SQL(object_type),
                                schema_name=sql.Identifier(schema_name),
                                view_name=sql.Identifier(view_name),
                            ))

                        if live_exists:
                            # Atomic 3-step swap: live -> old, staging -> live, drop old.
                            cur.execute(sql.SQL('''
                                                ALTER TABLE {table_schema}.{stream_table} RENAME TO {stream_table_old};
                                                ALTER TABLE {table_schema}.{version_table} RENAME TO {stream_table};
                                                DROP TABLE {table_schema}.{stream_table_old};
                                                ''').format(
                                table_schema=sql.Identifier(self.postgres_schema),
                                stream_table_old=sql.Identifier(old_table_name),
                                stream_table=sql.Identifier(table_name),
                                version_table=sql.Identifier(versioned_table_name)))
                        else:
                            # Brand-new subtable: no live table to swap out, just
                            # promote the staging table to the clean name.
                            cur.execute(sql.SQL('''
                                                ALTER TABLE {table_schema}.{version_table} RENAME TO {stream_table};
                                                ''').format(
                                table_schema=sql.Identifier(self.postgres_schema),
                                stream_table=sql.Identifier(table_name),
                                version_table=sql.Identifier(versioned_table_name)))

                        # Fix the path in the swap's own transaction. Committed separately
                        # later, the live table was visible with the staging path in between,
                        # and a concurrent load created `<name>__1` for it (PQ-4755).
                        metadata = self._get_table_metadata(cur, table_name)

                        self.LOGGER.info('Activated {}, setting path to {}'.format(
                            metadata,
                            table_path
                        ))

                        metadata['path'] = table_path
                        self._set_table_metadata(cur, table_name, metadata)

                        self.conn.commit()

                        # re-create all views
                        data.reverse()
                        for view_data in data:
                            query = view_data['view_definition']
                            schema_name = view_data['schema_name']
                            view_name = view_data['view_name']
                            view_owner = view_data['view_owner']

                            view_type = view_data['view_type']
                            if view_type == 'v':
                                object_type = 'VIEW'

                            elif view_type == 'm':
                                object_type = 'MATERIALIZED VIEW'

                            else:
                                raise Exception(f"Unknown view type {view_type}")

                            check_option = view_data['check_option']
                            check_option_fragment = ''
                            if check_option == 'LOCAL':
                                check_option_fragment = "WITH LOCAL CHECK OPTION"
                            elif check_option == 'CASCADED':
                                check_option_fragment = "WITH CASCADED CHECK OPTION"

                            self.LOGGER.info(
                                f"Recreating dependent view \"{view_data['schema_name']}\".\"{view_data['view_name']}\" "
                                f"with metadata:\n"
                                f"{view_data}"
                            )

                            try:
                                cur.execute(
                                    sql.SQL(
                                        '''
                                        CREATE {object_type} {schema_name}.{view_name} AS {query} {check_option_fragment};
                                        '''
                                    ).format(
                                        object_type=sql.SQL(object_type),
                                        schema_name=sql.Identifier(schema_name),
                                        view_name=sql.Identifier(view_name),
                                        query=sql.SQL(query),
                                        check_option_fragment=sql.SQL(check_option_fragment),
                                    )
                                )

                                cur.execute(
                                    sql.SQL(
                                        '''
                                        ALTER {object_type} {schema_name}.{view_name} OWNER TO {view_owner};
                                        '''
                                    ).format(
                                        object_type=sql.SQL(object_type),
                                        schema_name=sql.Identifier(schema_name),
                                        view_name=sql.Identifier(view_name),
                                        view_owner=sql.Identifier(view_owner),
                                    )
                                )

                                self.conn.commit()
                            except Exception as ex:
                                message = '{} - Exception re-creating view {}: {}'.format(
                                    stream_buffer.stream,
                                    view_name,
                                    ex)
                                self.LOGGER.exception(message)
                                self.conn.rollback()
            except Exception as ex:
                message = '{} - Exception activating table version {}'.format(
                    stream_buffer.stream,
                    version)
                self.LOGGER.exception(message)
                self.conn.rollback()
                raise PostgresError(message, ex)

    def _validate_identifier(self, identifier):
        if not identifier:
            raise PostgresError('Identifier must be non empty.')

        if self.IDENTIFIER_FIELD_LENGTH < len(identifier):
            raise PostgresError('Length of identifier must be less than or equal to {}. Got {} for `{}`'.format(
                self.IDENTIFIER_FIELD_LENGTH,
                len(identifier),
                identifier
            ))

        if not bool(regex.match(r'^[\p{Alphabetic}_].*$', identifier)):
            raise PostgresError(
                'Identifier must start with a lower case letter, or underscore. Got `{}` for `{}`'.format(
                    identifier[0],
                    identifier
                ))

        if not bool(regex.match(r'^[\p{posix_alnum}_$].*$', identifier)):
            raise PostgresError(
                'Identifier must only contain lower case letters, numbers, underscores, or dollar signs. Got `{}` for `{}`'.format(
                    re.findall(r'[^0-9]', '1234a567')[0],
                    identifier
                ))

        return True

    def canonicalize_identifier(self, identifier):
        if not identifier:
            identifier = '_'

        return re.sub(r'[^\w\d_$]', '_', identifier.lower())

    def add_key_properties(self, cur, table_name, key_properties):
        if not key_properties:
            return None

        metadata = self._get_table_metadata(cur, table_name)

        if not 'key_properties' in metadata:
            metadata['key_properties'] = key_properties
            self._set_table_metadata(cur, table_name, metadata)

    def add_table(self, cur, path, name, metadata):
        self._validate_identifier(name)

        create_table_sql = sql.SQL('CREATE TABLE {}.{}').format(
            sql.Identifier(self.postgres_schema),
            sql.Identifier(name))

        cur.execute(sql.SQL('{} ();').format(create_table_sql))

        self._set_table_metadata(cur, name, {'path': path,
                                             'version': metadata.get('version', None),
                                             'schema_version': metadata['schema_version']})

    def add_table_mapping(self, cur, from_path, metadata):
        mapping = self.add_table_mapping_helper(from_path, self.table_mapping_cache)

        if not mapping['exists']:
            self.table_mapping_cache[from_path] = mapping['to']

        return mapping['to']

    def add_primary_key(self, cur, table_name, column_names):

        cur.execute(sql.SQL('ALTER TABLE {table_schema}.{table_name} ADD PRIMARY KEY ({column_names});').format(
            table_schema=sql.Identifier(self.postgres_schema),
            table_name=sql.Identifier(table_name),
            column_names=sql.SQL(', ').join(sql.Identifier(self.canonicalize_identifier(column_name)) for column_name in column_names)
        ))

    def _get_update_sql(self, target_table_name, temp_table_name, key_properties, columns, subkeys):
        full_table_name = sql.SQL('{}.{}').format(
            sql.Identifier(self.postgres_schema),
            sql.Identifier(target_table_name))
        full_temp_table_name = sql.SQL('{}.{}').format(
            sql.Identifier(self.postgres_schema),
            sql.Identifier(temp_table_name))

        pk_temp_select_list = []
        pk_temp_select_dedupped_list = []
        pk_where_list = []
        pk_null_list = []
        cxt_where_list = []
        for pk in key_properties:
            pk_identifier = sql.Identifier(pk)
            pk_temp_select_list.append(sql.SQL('{}.{}::varchar').format(full_temp_table_name, pk_identifier))
            pk_temp_select_dedupped_list.append(sql.SQL('"dedupped".{}::varchar').format(pk_identifier))

            pk_where_list.append(
                sql.SQL('{table}.{pk} = "dedupped".{pk}').format(
                    table=full_table_name,
                    temp_table=full_temp_table_name,
                    pk=pk_identifier))

            pk_null_list.append(
                sql.SQL('{table}.{pk} IS NULL').format(
                    table=full_table_name,
                    pk=pk_identifier))

            cxt_where_list.append(
                sql.SQL('{table}.{pk} = "pks".{pk}').format(
                    table=full_table_name,
                    pk=pk_identifier))
        pk_temp_select = sql.SQL(', ').join(pk_temp_select_list)
        pk_temp_select_concat = sql.SQL(' || ').join(pk_temp_select_list)
        pk_temp_select_concat_dedupped = sql.SQL(' || ').join(pk_temp_select_dedupped_list)
        pk_where = sql.SQL(' AND ').join(pk_where_list)
        pk_null = sql.SQL(' AND ').join(pk_null_list)
        cxt_where = sql.SQL(' AND ').join(cxt_where_list)

        sequence_join = sql.SQL(' AND "dedupped".{} >= {}.{}').format(
            sql.Identifier(singer.SEQUENCE),
            full_table_name,
            sql.Identifier(singer.SEQUENCE))

        distinct_order_by = sql.SQL(' ORDER BY {}, {}.{} DESC').format(
            pk_temp_select,
            full_temp_table_name,
            sql.Identifier(singer.SEQUENCE))

        if len(subkeys) > 0:
            pk_temp_subkey_select_list = []
            for pk in (key_properties + subkeys):
                pk_temp_subkey_select_list.append(sql.SQL('{}.{}').format(full_temp_table_name,
                                                                          sql.Identifier(pk)))
            insert_distinct_on = sql.SQL(', ').join(pk_temp_subkey_select_list)

            insert_distinct_order_by = sql.SQL(' ORDER BY {}, {}.{} DESC').format(
                insert_distinct_on,
                full_temp_table_name,
                sql.Identifier(singer.SEQUENCE))
        else:
            insert_distinct_on = pk_temp_select
            insert_distinct_order_by = distinct_order_by

        insert_columns_list = []
        dedupped_columns_list = []
        compare_list = []
        for column in columns:
            insert_columns_list.append(sql.SQL('{}').format(sql.Identifier(column)))
            dedupped_columns_list.append(sql.SQL('{}.{}').format(sql.Identifier('dedupped'),
                                                                 sql.Identifier(column)))
            if not column.startswith("_sdc_"):
                compare_list.append(sql.SQL('({full_table}.{column} = {dedupped}.{column} OR ({full_table}.{column} is NULL AND {dedupped}.{column} is NULL))').format(
                    full_table=full_table_name,
                    column=sql.Identifier(column),
                    dedupped=sql.Identifier('dedupped'),
                    ))
        insert_columns = sql.SQL(', ').join(insert_columns_list)
        dedupped_columns = sql.SQL(', ').join(dedupped_columns_list)
        if not compare_list:
            compare = sql.SQL('false')
        else:
            compare = sql.SQL(' AND ').join(compare_list)

        return sql.SQL('''
            DELETE FROM {temp_table} WHERE {pk_temp_select_concat} IN (SELECT {pk_temp_select_concat_dedupped} FROM {temp_table} as "dedupped" JOIN {table} ON {pk_where}{sequence_join} WHERE {compare});
            DELETE FROM {table} USING (
                    SELECT "dedupped".*
                    FROM (
                        SELECT *,
                               ROW_NUMBER() OVER (PARTITION BY {pk_temp_select}
                                                  {distinct_order_by}) AS "pk_ranked"
                        FROM {temp_table}
                        {distinct_order_by}) AS "dedupped"
                    JOIN {table} ON {pk_where}{sequence_join}
                    WHERE pk_ranked = 1
                ) AS "pks" WHERE {cxt_where};
            INSERT INTO {table}({insert_columns}) (
                SELECT {dedupped_columns}
                FROM (
                    SELECT *,
                           ROW_NUMBER() OVER (PARTITION BY {insert_distinct_on}
                                              {insert_distinct_order_by}) AS "pk_ranked"
                    FROM {temp_table}
                    {insert_distinct_order_by}) AS "dedupped"
                LEFT JOIN {table} ON {pk_where}
                WHERE pk_ranked = 1 AND {pk_null}
            );
            DROP TABLE {temp_table};
            ''').format(table=full_table_name,
                        temp_table=full_temp_table_name,
                        pk_temp_select=pk_temp_select,
                        pk_temp_select_concat=pk_temp_select_concat,
                        pk_temp_select_concat_dedupped=pk_temp_select_concat_dedupped,
                        pk_where=pk_where,
                        cxt_where=cxt_where,
                        sequence_join=sequence_join,
                        distinct_order_by=distinct_order_by,
                        pk_null=pk_null,
                        insert_distinct_on=insert_distinct_on,
                        insert_distinct_order_by=insert_distinct_order_by,
                        insert_columns=insert_columns,
                        dedupped_columns=dedupped_columns,
                        compare=compare)

    def serialize_table_record_null_value(self, remote_schema, streamed_schema, field, value):
        if value is None:
            return RESERVED_NULL_DEFAULT
        return value

    def serialize_table_record_datetime_value(self, remote_schema, streamed_schema, field, value):
        return _format_datetime(value)

    def serialize_table_record_date_value(self, remote_schema, streamed_schema, field, value):
        return _format_date(value)

    def persist_csv_rows(self,
                         cur,
                         remote_schema,
                         temp_table_name,
                         columns,
                         csv_rows):

        copy = sql.SQL('COPY {}.{} ({}) FROM STDIN WITH CSV NULL AS {}').format(
            sql.Identifier(self.postgres_schema),
            sql.Identifier(temp_table_name),
            sql.SQL(', ').join(map(sql.Identifier, columns)),
            sql.Literal(RESERVED_NULL_DEFAULT))
        cur.copy_expert(copy, csv_rows)

        pattern = re.compile(singer.LEVEL_FMT.format('[0-9]+'))
        subkeys = list(filter(lambda header: re.match(pattern, header) is not None, columns))

        canonicalized_key_properties = [self.fetch_column_from_path((key_property,), remote_schema)[0]
                                        for key_property in remote_schema['key_properties']]

        update_sql = self._get_update_sql(remote_schema['name'],
                                          temp_table_name,
                                          canonicalized_key_properties,
                                          columns,
                                          subkeys)
        cur.execute(update_sql)

    def write_table_batch(self, cur, table_batch, metadata):
        remote_schema = table_batch['remote_schema']

        ## Create temp table to upload new data to
        target_table_name = self.canonicalize_identifier(TEMP_TABLE_MARKER + str(uuid.uuid4()))
        cur.execute(sql.SQL('''
            CREATE TABLE {schema}.{temp_table} (LIKE {schema}.{table})
        ''').format(
            schema=sql.Identifier(self.postgres_schema),
            temp_table=sql.Identifier(target_table_name),
            table=sql.Identifier(remote_schema['name'])
        ))

        ## Stamp the run id on the batch table. CREATE TABLE ... (LIKE ...) copies no
        ## comment, and this table is the one left behind when a run dies between the
        ## CREATE above and the DROP at the end of the upsert in _get_update_sql.
        ## commit=False: this runs between record batches, and committing here would
        ## publish the preceding batches' rows into the live table early.
        self._set_table_metadata(cur, target_table_name, {}, commit=False)

        ## Make streamable CSV records
        csv_headers = list(remote_schema['schema']['properties'].keys())
        rows_iter = iter(table_batch['records'])

        def transform():
            try:
                row = next(rows_iter)

                with io.StringIO() as out:
                    writer = csv.DictWriter(out, csv_headers)
                    writer.writerow(row)
                    return out.getvalue()
            except StopIteration:
                return ''

        csv_rows = TransformStream(transform)

        ## Persist csv rows
        self.persist_csv_rows(cur,
                              remote_schema,
                              target_table_name,
                              csv_headers,
                              csv_rows)

        return len(table_batch['records'])

    def add_column(self, cur, table_name, column_name, column_schema):

        cur.execute(sql.SQL('''
            ALTER TABLE {table_schema}.{table_name}
            ADD COLUMN {column_name} {data_type};
        ''').format(
            table_schema=sql.Identifier(self.postgres_schema),
            table_name=sql.Identifier(table_name),
            column_name=sql.Identifier(column_name),
            data_type=sql.SQL(self.json_schema_to_sql_type(column_schema))))

    def migrate_column(self, cur, table_name, from_column, to_column):
        cur.execute(sql.SQL('''
            UPDATE {table_schema}.{table_name}
            SET {to_column} = {from_column};
        ''').format(
            table_schema=sql.Identifier(self.postgres_schema),
            table_name=sql.Identifier(table_name),
            to_column=sql.Identifier(to_column),
            from_column=sql.Identifier(from_column)))

    def drop_column(self, cur, table_name, column_name):
        cur.execute(sql.SQL('''
            ALTER TABLE {table_schema}.{table_name}
            DROP COLUMN {column_name};
        ''').format(
            table_schema=sql.Identifier(self.postgres_schema),
            table_name=sql.Identifier(table_name),
            column_name=sql.Identifier(column_name)))

    def make_column_nullable(self, cur, table_name, column_name):
        cur.execute(sql.SQL('''
            ALTER TABLE {table_schema}.{table_name}
            ALTER COLUMN {column_name} DROP NOT NULL;
        ''').format(
            table_schema=sql.Identifier(self.postgres_schema),
            table_name=sql.Identifier(table_name),
            column_name=sql.Identifier(column_name)))

    def add_index(self, cur, table_name, column_names):
        index_name = 'tp_{}_{}_idx'.format(table_name, "_".join(column_names))

        if len(index_name) > self.IDENTIFIER_FIELD_LENGTH:
            index_name = self.canonicalize_identifier(str(uuid.uuid4()))
            index_name = 'tp_{}'.format(index_name)

        cur.execute(sql.SQL('''
            CREATE INDEX {index_name}
            ON {table_schema}.{table_name}
            ({column_names});
        ''').format(
            index_name=sql.Identifier(index_name),
            table_schema=sql.Identifier(self.postgres_schema),
            table_name=sql.Identifier(table_name),
            column_names=sql.SQL(', ').join(sql.Identifier(column_name) for column_name in column_names)))

    def _set_table_metadata(self, cur, table_name, metadata, commit=True):
        """
        Given a Metadata dict, set it as the comment on the given table.
        :param self: Postgres
        :param cur: Pscyopg.Cursor
        :param table_name: String
        :param metadata: Metadata Dict
        :param commit: Whether to commit the open transaction afterwards. Schema
            setup callers rely on the commit; callers writing between record
            batches must pass False, or they publish half a batch's rows early.
        :return: None
        """
        # Postgres has a single metadata slot per table (COMMENT ON TABLE ->
        # pg_description), which already holds the Singer mappings, so the pipeline
        # run id has to ride along inside the same JSON envelope -- writing it
        # separately would clobber them. Readers are unaffected: they look up their
        # own keys and ignore the rest.
        #
        # Only temp tables are stamped, and live tables are actively UNstamped:
        # activate_version renames a pqtemp__ staging table onto the live name, and
        # Postgres carries the comment across ALTER TABLE ... RENAME, so a published
        # table would otherwise inherit and keep a stale run id.
        metadata = dict(metadata)
        run_id = os.environ.get(PIPELINE_RUN_ID_ENV_VAR)
        if run_id and table_name.startswith(TEMP_TABLE_MARKER):
            metadata[PQ_RUN_ID_KEY] = run_id
        else:
            metadata.pop(PQ_RUN_ID_KEY, None)

        cur.execute(sql.SQL('COMMENT ON TABLE {}.{} IS {};').format(
            sql.Identifier(self.postgres_schema),
            sql.Identifier(table_name),
            sql.Literal(json.dumps(metadata))))
        if commit:
            cur.connection.commit()

    def _get_table_metadata(self, cur, table_name):
        cur.execute(sql.SQL('''
            SELECT EXISTS (
                SELECT 1 FROM pg_tables
                WHERE schemaname = {} AND
                      tablename = {});
        ''').format(
            sql.Literal(self.postgres_schema),
            sql.Literal(table_name)))
        table_exists = cur.fetchone()[0]

        if not table_exists:
            return None

        cur.execute(
            sql.SQL('SELECT description FROM pg_description WHERE objoid = {}::regclass;').format(
                sql.Literal(
                    '"{}"."{}"'.format(self.postgres_schema, table_name))))
        comment = cur.fetchone()[0]

        if comment:
            try:
                comment_meta = json.loads(comment)
            except:
                self.LOGGER.exception('Could not load table comment metadata')
                raise
        else:
            comment_meta = None

        return comment_meta

    def add_column_mapping(self, cur, table_name, from_path, to_name, mapped_schema):
        metadata = self._get_table_metadata(cur, table_name)

        if not metadata:
            metadata = {}

        if not 'mappings' in metadata:
            metadata['mappings'] = {}

        mapping = {'type': json_schema.get_type(mapped_schema),
                   'from': from_path}

        if 't' == json_schema.shorthand(mapped_schema):
            mapping['format'] = 'date-time'
        elif 'd' == json_schema.shorthand(mapped_schema):
            mapping['format'] = 'date'

        metadata['mappings'][to_name] = mapping

        self._set_table_metadata(cur, table_name, metadata)

    def drop_column_mapping(self, cur, table_name, mapped_name):
        metadata = self._get_table_metadata(cur, table_name)

        if not metadata:
            metadata = {}

        if not 'mappings' in metadata:
            metadata['mappings'] = {}

        metadata['mappings'].pop(mapped_name, None)

        self._set_table_metadata(cur, table_name, metadata)

    def new_table_indexes(self, schema):
        if self.add_upsert_indexes:
            upsert_index_column_names = deepcopy(schema.get('key_properties', []))

            for column_name__or__path in schema['schema']['properties'].keys():
                column_path = column_name__or__path
                if isinstance(column_name__or__path, str):
                    column_path = (column_name__or__path,)

                if len(column_path) == 1:
                    if column_path[0] == '_sdc_sequence' or column_path[0].startswith('_sdc_level_'):
                        upsert_index_column_names.append(column_path[0])

            return [list(map(self.canonicalize_identifier, upsert_index_column_names))]
        else:
            return []

    def is_table_empty(self, cur, table_name):
        cur.execute(sql.SQL('SELECT EXISTS (SELECT * FROM {}.{});').format(
            sql.Identifier(self.postgres_schema),
            sql.Identifier(table_name)))

        return not cur.fetchall()[0][0]

    def get_table_schema(self, cur, name):
        return self.__get_table_schema(cur, name)

    def __get_table_schema(self, cur, name):
        # Purely exists for migration purposes. DO NOT CALL DIRECTLY
        cur.execute(sql.SQL('''
            SELECT column_name, data_type, is_nullable FROM information_schema.columns
            WHERE table_schema = {} and table_name = {};
        ''').format(
            sql.Literal(self.postgres_schema), sql.Literal(name)))

        properties = {}
        for column in cur.fetchall():
            properties[column[0]] = self.sql_type_to_json_schema(column[1], column[2] == 'YES')

        metadata = self._get_table_metadata(cur, name)

        if metadata is None and not properties:
            return None

        if metadata is None:
            metadata = {'version': None}

        metadata['name'] = name
        metadata['type'] = 'TABLE_SCHEMA'
        metadata['schema'] = {'properties': properties}

        return metadata

    def sql_type_to_json_schema(self, sql_type, is_nullable):
        """
        Given a string representing a SQL column type, and a boolean indicating whether
        the associated column is nullable, return a compatible JSONSchema structure.
        :param sql_type: string
        :param is_nullable: boolean
        :return: JSONSchema
        """
        _format = None
        if sql_type == 'timestamp with time zone':
            json_type = 'string'
            _format = 'date-time'
        elif sql_type == 'date':
            json_type = 'string'
            _format = 'date'
        elif sql_type == 'bigint':
            json_type = 'integer'
        elif sql_type == 'double precision':
            json_type = 'number'
        elif sql_type == 'boolean':
            json_type = 'boolean'
        elif sql_type == 'text':
            json_type = 'string'
        else:
            raise PostgresError('Unsupported type `{}` in existing target table'.format(sql_type))

        json_type = [json_type]
        if is_nullable:
            json_type.append(json_schema.NULL)

        ret_json_schema = {'type': json_type}
        if _format:
            ret_json_schema['format'] = _format

        return ret_json_schema

    def json_schema_to_sql_type(self, schema):
        _type = json_schema.get_type(schema)
        not_null = True
        ln = len(_type)
        if ln == 1:
            _type = _type[0]
        if ln == 2 and json_schema.NULL in _type:
            not_null = False
            if _type.index(json_schema.NULL) == 0:
                _type = _type[1]
            else:
                _type = _type[0]
        elif ln > 2:
            raise PostgresError('Multiple types per column not supported')

        sql_type = 'text'

        if 'format' in schema and _type == 'string':
            if schema['format'] == 'date-time':
                sql_type = 'timestamp with time zone'
            elif schema['format'] == 'date':
                sql_type = 'date'
        elif _type == 'boolean':
            sql_type = 'boolean'
        elif _type == 'integer':
            sql_type = 'bigint'
        elif _type == 'number':
            sql_type = 'double precision'

        if not_null:
            sql_type += ' NOT NULL'

        return sql_type
