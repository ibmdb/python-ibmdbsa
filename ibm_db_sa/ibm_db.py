# +--------------------------------------------------------------------------+
# |  Licensed Materials - Property of IBM                                    |
# |                                                                          |
# | (C) Copyright IBM Corporation 2008, 2016.                                |
# +--------------------------------------------------------------------------+
# | This module complies with SQLAlchemy 0.8 and is                          |
# | Licensed under the Apache License, Version 2.0 (the "License");          |
# | you may not use this file except in compliance with the License.         |
# | You may obtain a copy of the License at                                  |
# | http://www.apache.org/licenses/LICENSE-2.0 Unless required by applicable |
# | law or agreed to in writing, software distributed under the License is   |
# | distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY |
# | KIND, either express or implied. See the License for the specific        |
# | language governing permissions and limitations under the License.        |
# +--------------------------------------------------------------------------+
# | Authors: Alex Pitigoi, Abhigyan Agrawal, Rahul Priyadarshi,Abhinav Radke |
# | Contributors: Jaimy Azle, Mike Bayer,Hemlata Bhatt                       |
# +--------------------------------------------------------------------------+

import re
import warnings
import decimal
from collections.abc import MutableMapping, Sequence
from typing import Any, cast

from sqlalchemy import __version__ as SA_VERSION_STR
from sqlalchemy import types as sa_types
from sqlalchemy import util
from sqlalchemy.engine import result as _result
from sqlalchemy.engine.url import URL
from sqlalchemy.exc import ArgumentError

from .base import DB2Dialect, DB2ExecutionContext, DECFLOAT, XML
from .logger import init_ibmdbsa_logging, log_entry_exit, logger

m = re.match(r"^\s*(\d+)\.(\d+)", SA_VERSION_STR)
SA_VERSION_MM = (int(m.group(1)), int(m.group(2))) if m else (0, 0)

if SA_VERSION_MM < (2, 0):
    from sqlalchemy import processors
else:
    from sqlalchemy.engine import processors

SQL_TXN_READ_UNCOMMITTED = 1
SQL_TXN_READ_COMMITTED = 2
SQL_TXN_REPEATABLE_READ = 4
SQL_TXN_SERIALIZABLE = 8
SQL_ATTR_TXN_ISOLATION = 108


class _IBM_Numeric_ibm_db(sa_types.Numeric):
   @log_entry_exit
   def result_processor(self, dialect, coltype):
       logger.debug("Creating result processor for _IBM_Numeric_ibm_db")
       def to_float(value):
           logger.debug("Processing numeric result value: %s", value)
           if value is None:
               return None
           else:
               return float(value)
       if self.asdecimal:
           logger.debug("Returning None processor since asdecimal=True")
           return None
       else:
           logger.debug("Returning float conversion processor")
           return to_float


class _IBM_Float_ibm_db(sa_types.Float):
    """Float mapped explicitly so it keeps Float's own result handling rather
    than being adapted to the Numeric colspec.

    The bind side is left as pass-through (SQLAlchemy's native behaviour): the
    executemany homogeneity coercion that ibm_db needs is applied centrally in
    DB2Dialect_ibm_db.do_executemany, not per value, so a single bound value is
    never altered (its exact Python type/precision is preserved).
    """


class _IBM_Binary_ibm_db(sa_types._Binary):
    """Bind binary values as bytes.

    SQLAlchemy binds binary values through dbapi.Binary, which ibm_db_dbi
    implements as memoryview. With executemany, ibm_db rejects a memoryview for
    BINARY, VARBINARY and FOR BIT DATA columns (SQL0302N) and stores its repr
    text ("<memory at 0x...>") in BLOB columns. bytes work in both paths.
    """

    def bind_processor(self, dialect):
        def process(value):
            return None if value is None else bytes(value)
        return process


# DB2 stores XML parsed, without a declaration. On fetch the CLI serializes it
# with a byte order mark and a UTF-16 declaration, even for a document stored
# with a UTF-8 declaration, which is wrong for a Python str.
_CLI_XML_PREFIX = re.compile(r'\A\ufeff?(?:<\?xml version="1\.0" encoding="UTF-16" \?>)?')


class _IBM_XML_ibm_db(XML):
    def result_processor(self, dialect, coltype):
        def process(value):
            if isinstance(value, str):
                return _CLI_XML_PREFIX.sub("", value, count=1)
            return value
        return process


_CURRENT_SCHEMA_SQL = "SELECT CURRENT SCHEMA FROM SYSIBM.SYSDUMMY1"

_DISCONNECT_MESSAGES = (
    'Connection is not active',
    'connection is no longer active',
    'Connection Resource cannot be found',
    'SQL30081N',
    'CLI0108E',
    'CLI0106E',
    'SQL1224N',
)


class DB2ExecutionContext_ibm_db(DB2ExecutionContext):
    _callproc_result = None
    _out_parameters = None

    @log_entry_exit
    def get_lastrowid(self):
        logger.debug("Fetching last inserted row id")
        return self.cursor.last_identity_val

    @log_entry_exit
    def pre_exec(self):
        # check for the compiled_parameters attribute in self
        logger.debug("Executing pre_exec checks")
        if hasattr(self, "compiled_parameters"):
            # if a single execute, check for outparams
            logger.debug("Compiled parameters detected")
            if len(self.compiled_parameters) == 1:
                for bindparam in self.compiled.binds.values():
                    if bindparam.isoutparam:
                        logger.debug("OUT parameter detected")
                        self._out_parameters = True
                        break
        else:
            logger.debug("No compiled_parameters attribute found")

    @log_entry_exit
    def get_result_proxy(self):
        logger.debug("Creating result proxy")
        if self._callproc_result and self._out_parameters:
            if SA_VERSION_MM < (0, 8):
                result = base.ResultProxy(self)
            else:
                result = _result.ResultProxy(self)
            result.out_parameters = {}
            for bindparam in self.compiled.binds.values():
                if bindparam.isoutparam:
                    name = self.compiled.bind_names[bindparam]
                    logger.debug("Processing OUT parameter: %s", name)
                    result.out_parameters[name] = \
                        self._callproc_result[self.compiled.positiontup.index(name)]
            return result
        else:
            if SA_VERSION_MM < (0, 8):
                result = base.ResultProxy(self)
            else:
                result = _result.ResultProxy(self)
            return result


class DB2Dialect_ibm_db(DB2Dialect):
    driver = 'ibm_db_sa'
    supports_unicode_statements = True
    # Pass str binds straight to ibm_db, which handles VARGRAPHIC/DBCLOB natively;
    # with False, SA 1.4 pre-encodes str binds to UTF-8 bytes.
    supports_unicode_binds = True
    supports_statement_cache = True
    supports_sane_rowcount = True
    supports_sane_multi_rowcount = False
    # ibm_db binds Decimal as SQL_C_CHAR without a float conversion, and
    # ibm_db_dbi returns Decimal for DECIMAL/NUMERIC columns.
    supports_native_decimal = True
    supports_char_length = True
    supports_default_values = False
    supports_multivalues_insert = True
    execution_ctx_cls = DB2ExecutionContext_ibm_db

    colspecs = util.update_copy(
        DB2Dialect.colspecs,
        {
            sa_types.Numeric: _IBM_Numeric_ibm_db,
            sa_types._Binary: _IBM_Binary_ibm_db,
            # DECFLOAT is a Numeric but keeps its own processors.
            DECFLOAT: DECFLOAT,
            XML: _IBM_XML_ibm_db,
            # Keep Float's own result handling (and executemany coercion)
            # instead of being adapted to _IBM_Numeric_ibm_db.
            sa_types.Float: _IBM_Float_ibm_db,
        }
    )

    if SA_VERSION_MM < (2, 0):
        @classmethod
        @log_entry_exit
        def dbapi(cls):
            """ Returns: the underlying DBAPI driver module

            SQLAlchemy < 2.0 core calls the ``dbapi()`` classmethod to load the
            DBAPI module, so it is kept here.
            """
            logger.debug("Importing ibm_db_dbi DBAPI module")
            import ibm_db_dbi as module
            return module

        @classmethod
        @log_entry_exit
        def import_dbapi(cls):
            """ Returns the underlying DBAPI driver module. Provided under the
            2.0 name ``import_dbapi()`` so callers resolve it on < 2.0 too.
            """
            logger.debug("Importing ibm_db_dbi DBAPI module")
            import ibm_db_dbi as module
            return module
    else:
        @classmethod
        @log_entry_exit
        def import_dbapi(cls):
            """ Returns the underlying DBAPI driver module """
            logger.debug("Importing ibm_db_dbi DBAPI module")
            import ibm_db_dbi as module
            return module

    @log_entry_exit
    def do_execute(self, cursor, statement, parameters, context=None):
        logger.debug("Executing SQL statement")
        logger.debug("Statement: %s", statement)
        logger.debug("Parameters: %s", parameters)
        if context and context._out_parameters:
            logger.debug("Detected stored procedure execution")
            statement = statement.split('(', 1)[0].split()[1]
            context._callproc_result = cursor.callproc(statement, parameters)
        else:
            if ("round(" in statement.casefold()) and self.dbms_name == "DB2":
                logger.debug("Applying round() workaround for DB2")
                value_index = 0
                while '?' in statement and value_index < len(parameters):
                    statement = statement.replace('?', str(parameters[value_index]), 1)
                    value_index += 1
                cursor.execute(statement)
            else:
                cursor.execute(statement, parameters)

    @staticmethod
    def _bind_types(context):
        """Return the positional bind types of a compiled statement, or None."""
        compiled = getattr(context, "compiled", None)
        positiontup = getattr(compiled, "positiontup", None)
        bind_names = getattr(compiled, "bind_names", None)
        if not positiontup or not bind_names:
            return None
        by_name = {name: bind for bind, name in bind_names.items()}
        if any(name not in by_name for name in positiontup):
            return None
        return [by_name[name].type for name in positiontup]

    @staticmethod
    def _homogenize_numeric_columns(parameters, bind_types=None):
        """Coerce executemany columns that mix int/float/Decimal to one Python
        type so ibm_db's bulk bind accepts the batch; uniform columns are left as-is.
        """
        if not isinstance(parameters, (list, tuple)) or len(parameters) < 2:
            return parameters
        if not all(isinstance(row, (list, tuple)) for row in parameters):
            return parameters
        ncols = len(parameters[0])
        if ncols == 0 or any(len(row) != ncols for row in parameters):
            return parameters
        if bind_types is not None and len(bind_types) != ncols:
            bind_types = None

        rows = None
        for col in range(ncols):
            col_type = bind_types[col] if bind_types is not None else None
            # With known bind types, only Numeric/Float columns are considered
            # (Float is not a Numeric subclass on SQLAlchemy 2.1).
            if col_type is not None and not isinstance(col_type, sa_types.NullType):
                if not isinstance(col_type, (sa_types.Numeric, sa_types.Float)):
                    continue
            saw_decimal = saw_float = saw_int = saw_other = False
            for row in parameters:
                value = row[col]
                if value is None:
                    continue
                if isinstance(value, bool):
                    saw_other = True
                elif isinstance(value, decimal.Decimal):
                    saw_decimal = True
                elif isinstance(value, float):
                    saw_float = True
                elif isinstance(value, int):
                    saw_int = True
                else:
                    saw_other = True
            if saw_other:
                continue
            if sum((saw_decimal, saw_float, saw_int)) < 2:
                continue  # already a single numeric type (or all None)
            # DECIMAL columns use Decimal (lossless); FLOAT columns use float, as ibm_db
            # on SA 1.4 can't bind Decimal to FLOAT/DOUBLE (CLI0100E).
            if isinstance(col_type, sa_types.Numeric) and not isinstance(
                col_type, sa_types.Float
            ):
                target = decimal.Decimal
            elif saw_decimal and SA_VERSION_MM >= (2, 0):
                target = decimal.Decimal
            else:
                target = float
            if rows is None:
                rows = [list(row) for row in parameters]
            for row in rows:
                value = row[col]
                if value is None or isinstance(value, target):
                    continue
                row[col] = (
                    decimal.Decimal(str(value))
                    if target is decimal.Decimal
                    else float(value)
                )

        if rows is None:
            return parameters
        return [tuple(row) for row in rows]

    @log_entry_exit
    def do_executemany(self, cursor, statement, parameters, context=None):
        logger.debug("Executing SQL statement (executemany)")
        parameters = self._homogenize_numeric_columns(
            parameters, self._bind_types(context)
        )
        cursor.executemany(statement, parameters)


    @log_entry_exit
    def _get_server_version_info(self, connection):
        logger.debug("Fetching DB2 server version")
        version = connection.connection.server_info()
        logger.debug("Server version info: %s", version)
        return version

    _isolation_lookup = set(['READ STABILITY', 'RS', 'UNCOMMITTED READ', 'UR',
                             'CURSOR STABILITY', 'CS', 'REPEATABLE READ', 'RR'])

    _isolation_levels_cli = {'RR': SQL_TXN_SERIALIZABLE, 'REPEATABLE READ': SQL_TXN_SERIALIZABLE,
                             'UR': SQL_TXN_READ_UNCOMMITTED, 'UNCOMMITTED READ': SQL_TXN_READ_UNCOMMITTED,
                             'RS': SQL_TXN_REPEATABLE_READ, 'READ STABILITY': SQL_TXN_REPEATABLE_READ,
                             'CS': SQL_TXN_READ_COMMITTED, 'CURSOR STABILITY': SQL_TXN_READ_COMMITTED}

    _isolation_levels_returned = {value: key for key, value in _isolation_levels_cli.items()}

    @log_entry_exit
    def _get_cli_isolation_levels(self, level):
        logger.debug("Fetching CLI isolation level mapping for: %s", level)
        value = self._isolation_levels_cli[level]
        logger.debug("CLI isolation level value: %s", value)
        return value

    @log_entry_exit
    def set_isolation_level(self, connection, level):
        logger.debug("Requested isolation level: %s", level)
        if level is None:
            logger.debug("Isolation level is None, defaulting to CS")
            level = 'CS'
        else:
            if len(level.strip()) < 1:
                logger.debug("Isolation level empty after strip, defaulting to CS")
                level = 'CS'
        level = level.upper().replace("-", " ").replace("_", " ")
        logger.debug("Normalized isolation level: %s", level)
        if level not in self._isolation_lookup:
            logger.error("Invalid isolation level requested: %s", level)
            raise ArgumentError(
                "Invalid value '%s' for isolation_level. "
                "Valid isolation levels for %s are %s" %
                (level, self.name, ", ".join(self._isolation_lookup))
            )
        attrib = {SQL_ATTR_TXN_ISOLATION: self._get_cli_isolation_levels(level)}
        logger.debug("Setting isolation level with attributes: %s", attrib)
        res = connection.set_option(attrib)
        logger.debug("Isolation level set result: %s", res)

    @log_entry_exit
    def get_isolation_level(self, connection):
        logger.debug("Retrieving current isolation level")
        attrib = SQL_ATTR_TXN_ISOLATION
        res = connection.get_option(attrib)
        logger.debug("Raw isolation level value from connection: %s", res)
        val = self._isolation_levels_returned[res]
        logger.debug("Mapped isolation level: %s", val)
        return val

    @log_entry_exit
    def reset_isolation_level(self, connection):
        logger.debug("Resetting isolation level to default (CS)")
        self.set_isolation_level(connection, 'CS')

    def create_connect_args(
        self, url: URL
    ) -> tuple[Sequence[str], MutableMapping[str, Any]]:
        url, _ = cast(tuple[URL, None], init_ibmdbsa_logging(url))
        logger.info("entry create_connect_args()")

        if url.database is None:
            raise ValueError(f"the engine URL `{url!r}` does not specify a database")

        if not url.host:
            logger.debug("Using DSN based connection")
            username = url.username or ""
            logger.debug(
                "DSN connection parameters -> database=%s user=%s",
                url.database,
                username,
            )
            logger.info("exit create_connect_args()")
            return (url.database, username, url.password or "", "", ""), {}

        logger.debug("Using full connection URL for remote DB2 server")
        params: dict[str, Any] = url.translate_connect_args(
            database="DATABASE",
            host="HOSTNAME",
            password="PWD",
            port="PORT",
            username="UID",
        )
        for k, v in params.items():
            if k == "PWD":
                continue
            logger.debug(f"{k}: %s", v)
        params["PROTOCOL"] = "TCPIP"
        for k, v in url.query.items():
            logger.debug("Applying connection option: %s=%s", k, v)
        # This doesn't handle the tuple of strings scenario, but neither does the original code.
        params |= url.query

        if url.password is None:
            safe_params = params
        else:
            safe_params = params | {"PWD": "****"}
            truncated_password, semicolon, _ = cast(str, url.password).partition(";")
            if semicolon:
                logger.debug("Password contains ';', truncating")
                warnings.warn(
                    "The provided password contained ';' and has been truncated. "
                    "This will become an exception in a future release.",
                    DeprecationWarning,
                )
                params["PWD"] = truncated_password

        safe_dsn = "".join(f"{k}={v};" for k, v in safe_params.items())
        logger.debug("Constructed DB2 DSN: %s", safe_dsn)
        dsn = "".join(f"{k}={v};" for k, v in params.items())
        logger.info("exit create_connect_args()")
        return (dsn, "", "", "", ""), {}

    # Retrieves current schema for the specified connection object
    @log_entry_exit
    def _get_default_schema_name(self, connection):
        logger.debug("Fetching current schema from DB2")
        # Ask the server directly, since ibm_db_dbi's get_current_schema() can return '' for DSN-based credentials.
        # Db2 for z/OS rejects a standalone VALUES statement (SQLCODE -142), so use SYSDUMMY1.
        if hasattr(connection, "exec_driver_sql"):
            result = connection.exec_driver_sql(_CURRENT_SCHEMA_SQL)
        else:  # SQLAlchemy < 1.4
            result = connection.execute(_CURRENT_SCHEMA_SQL)
        schema = result.scalar()
        schema = schema.strip() if schema else schema
        logger.debug("Current schema returned: %s", schema)
        normalized_schema_name = self.normalize_name(schema)
        logger.debug("Normalized schema: %s", normalized_schema_name)
        return normalized_schema_name

    # Checks if the DB_API driver error indicates an invalid connection. A
    # connection lost while fetching surfaces as the base ibm_db_dbi.Error.
    @log_entry_exit
    def is_disconnect(self, ex, connection, cursor):
        if isinstance(ex, self.dbapi.Error):
            for err_msg in _DISCONNECT_MESSAGES:
                if err_msg in str(ex):
                    logger.debug("Disconnect detected due to error: %s", err_msg)
                    return True
        return False

    # After a server restart or network failure ibm_db_dbi raises CLI0106E
    # ("Connection is closed") from close(); the pool then logged an error for
    # every connection it discarded.
    def do_close(self, dbapi_connection):
        try:
            dbapi_connection.close()
        except self.dbapi.Error as err:
            if "CLI0106E" not in str(err):
                raise

dialect = DB2Dialect_ibm_db
