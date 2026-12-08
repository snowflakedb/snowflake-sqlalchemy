#
# Copyright (c) 2012-2023 Snowflake Computing Inc. All rights reserved.
#
from __future__ import annotations

import itertools
import operator
import re
import string
import warnings
from functools import reduce
from typing import Any

from sqlalchemy import exc as sa_exc
from sqlalchemy import inspect, sql
from sqlalchemy import util as sa_util
from sqlalchemy.engine import default
from sqlalchemy.engine.interfaces import Dialect
from sqlalchemy.orm import context
from sqlalchemy.orm.context import _MapperEntity
from sqlalchemy.schema import (
    ForeignKeyConstraint,
    PrimaryKeyConstraint,
    Sequence,
    Table,
    UniqueConstraint,
)
from sqlalchemy.sql import compiler, crud, expression, functions, sqltypes
from sqlalchemy.sql import util as sql_util
from sqlalchemy.sql.base import CompileState
from sqlalchemy.sql.ddl import DropColumnComment, DropIndex, DropTableComment
from sqlalchemy.sql.elements import BinaryExpression, BindParameter, Label, quoted_name
from sqlalchemy.sql.expression import Executable
from sqlalchemy.sql.operators import OperatorType
from sqlalchemy.sql.schema import Column, Identity, IdentityOptions
from sqlalchemy.sql.selectable import Join, Lateral, Select, SelectState
from sqlalchemy.sql.type_api import TypeEngine

from ._constants import DIALECT_NAME, NOT_NULL
from .custom_commands import (
    AWSBucket,
    AzureContainer,
    CloudStorageLocation,
    CopyFormatter,
    CopyInto,
    CreateFileFormat,
    CreateStage,
    ExternalStage,
    GCSBucket,
    InsertMulti,
    MergeInto,
)
from .custom_types import (
    ARRAY,
    DECFLOAT,
    GEOGRAPHY,
    GEOMETRY,
    MAP,
    OBJECT,
    TIMESTAMP_LTZ,
    TIMESTAMP_NTZ,
    TIMESTAMP_TZ,
    VARIANT,
    VECTOR,
    _SemiStructuredJSONMixin,
)
from .exc import (
    CustomOptionsAreOnlySupportedOnSnowflakeTables,
    SnowflakeWarning,
    UnexpectedOptionTypeError,
)
from .functions import flatten
from .sql.custom_schema.custom_table_base import CustomTableBase
from .sql.custom_schema.options.table_option import TableOption
from .util import (
    _find_left_clause_to_join_from,
    _set_connection_interpolate_empty_sequences,
    _Snowflake_ORMJoin,
    _Snowflake_Selectable_Join,
    escape_backslashes,
    escape_string_literal_interior,
    requires_quotes,
    split_identifier_parts,
)


def _orm_select_compile_state_base() -> Any:
    """Return the ORM select compile-state base class.

    SA 2.1 privatised ``ORMSelectCompileState`` as ``_ORMSelectCompileState``.
    """
    private = getattr(context, "_ORMSelectCompileState", None)
    if private is not None:
        return private
    return context.ORMSelectCompileState  # type: ignore[attr-defined,unused-ignore]


_ORMSelectCompileStateBase: Any = _orm_select_compile_state_base()

RESERVED_WORDS = frozenset(
    [
        "ALL",  # ANSI Reserved words
        "ALTER",
        "AND",
        "ANY",
        "AS",
        "BETWEEN",
        "BY",
        "CHECK",
        "COLUMN",
        "CONNECT",
        "COPY",
        "CREATE",
        "CURRENT",
        "DELETE",
        "DISTINCT",
        "DROP",
        "ELSE",
        "EXISTS",
        "FOR",
        "FROM",
        "GRANT",
        "GROUP",
        "HAVING",
        "IN",
        "INSERT",
        "INTERSECT",
        "INTO",
        "IS",
        "LIKE",
        "NOT",
        "NULL",
        "OF",
        "ON",
        "OR",
        "ORDER",
        "REVOKE",
        "ROW",
        "ROWS",
        "SAMPLE",
        "SELECT",
        "SET",
        "START",
        "TABLE",
        "THEN",
        "TO",
        "TRIGGER",
        "UNION",
        "UNIQUE",
        "UPDATE",
        "VALUES",
        "WHENEVER",
        "WHERE",
        "WITH",
        "REGEXP",
        "RLIKE",
        "SOME",  # Snowflake Reserved words
        "MINUS",
        "INCREMENT",  # Oracle reserved words
    ]
)

# Snowflake DML:
# - UPDATE
# - INSERT
# - DELETE
# - MERGE
AUTOCOMMIT_REGEXP = re.compile(
    r"\s*(?:UPDATE|INSERT|DELETE|MERGE|COPY)", re.I | re.UNICODE
)
# used for quoting identifiers ie. table names, column names, etc.
ILLEGAL_INITIAL_CHARACTERS = frozenset({d for d in string.digits}.union({"$"}))


# used for quoting identifiers ie. table names, column names, etc.
ILLEGAL_IDENTIFIERS = frozenset({d for d in string.digits}.union({"_"}))

"""
Overwrite methods to handle Snowflake BCR change:
https://docs.snowflake.com/en/release-notes/bcr-bundles/2023_04/bcr-1057
- _join_determine_implicit_left_side
- _join_left_to_right
"""


# handle Snowflake BCR bcr-1057
@CompileState.plugin_for("default", "select")
class SnowflakeSelectState(SelectState):
    def __init__(self, statement: Any, compiler: Any, **kw: Any) -> None:
        self._is_snowflake = (
            compiler is not None and compiler.dialect.name == DIALECT_NAME
        )
        super().__init__(statement, compiler, **kw)

    def _setup_joins(self, args: Any, raw_columns: Any) -> None:
        if not self._is_snowflake:
            return super()._setup_joins(args, raw_columns)
        for right, onclause, left, flags in args:
            isouter = flags["isouter"]
            full = flags["full"]

            if left is None:
                (
                    left,
                    replace_from_obj_index,
                ) = self._join_determine_implicit_left_side(
                    raw_columns, left, right, onclause
                )
            else:
                replace_from_obj_index = self._join_place_explicit_left_side(left)

            if replace_from_obj_index is not None:
                # splice into an existing element in the
                # self._from_obj list
                left_clause = self.from_clauses[replace_from_obj_index]

                self.from_clauses = (
                    self.from_clauses[:replace_from_obj_index]
                    + (
                        _Snowflake_Selectable_Join(  # handle Snowflake BCR bcr-1057
                            left_clause,
                            right,
                            onclause,
                            isouter=isouter,
                            full=full,
                        ),
                    )
                    + self.from_clauses[replace_from_obj_index + 1 :]
                )
            else:
                self.from_clauses = self.from_clauses + (
                    # handle Snowflake BCR bcr-1057
                    _Snowflake_Selectable_Join(
                        left, right, onclause, isouter=isouter, full=full
                    ),
                )

    @sa_util.preload_module("sqlalchemy.sql.util")
    def _join_determine_implicit_left_side(
        self, raw_columns: Any, left: Any, right: Any, onclause: Any
    ) -> Any:
        if not self._is_snowflake:
            return super()._join_determine_implicit_left_side(
                raw_columns, left, right, onclause
            )

        replace_from_obj_index = None

        from_clauses = self.from_clauses

        if from_clauses:
            # handle Snowflake BCR bcr-1057
            indexes = _find_left_clause_to_join_from(from_clauses, right, onclause)

            if len(indexes) == 1:
                replace_from_obj_index = indexes[0]
                left = from_clauses[replace_from_obj_index]
        else:
            potential = {}
            statement = self.statement

            for from_clause in itertools.chain(
                itertools.chain.from_iterable(
                    [element._from_objects for element in raw_columns]
                ),
                itertools.chain.from_iterable(
                    [element._from_objects for element in statement._where_criteria]
                ),
            ):
                potential[from_clause] = ()

            all_clauses = list(potential.keys())
            # handle Snowflake BCR bcr-1057
            indexes = _find_left_clause_to_join_from(all_clauses, right, onclause)

            if len(indexes) == 1:
                left = all_clauses[indexes[0]]

        if len(indexes) > 1:
            raise sa_exc.InvalidRequestError(
                "Can't determine which FROM clause to join "
                "from, there are multiple FROMS which can "
                "join to this entity. Please use the .select_from() "
                "method to establish an explicit left side, as well as "
                "providing an explicit ON clause if not present already to "
                "help resolve the ambiguity."
            )
        elif not indexes:
            raise sa_exc.InvalidRequestError(
                "Don't know how to join to %r. "
                "Please use the .select_from() "
                "method to establish an explicit left side, as well as "
                "providing an explicit ON clause if not present already to "
                "help resolve the ambiguity." % (right,)
            )
        return left, replace_from_obj_index


# handle Snowflake BCR bcr-1057
@sql.base.CompileState.plugin_for("orm", "select")
class SnowflakeORMSelectCompileState(_ORMSelectCompileStateBase):
    # Set by _init_global_attributes (always called on SA 2.x).
    _is_snowflake = False
    from_clauses: Any

    def _init_global_attributes(self, statement: Any, compiler: Any, **kw: Any) -> None:
        """SA 2.x per-compilation setup hook for ORMSelectCompileState.

        Sets ``_is_snowflake`` to True only when the active compiler is using
        the Snowflake dialect.  This flag gates the BCR-1057 lateral-join
        workarounds in ``_join_determine_implicit_left_side`` and
        ``_join_left_to_right`` so they are applied exclusively to Snowflake
        queries and leave other dialects (PostgreSQL, SQLite, etc.) completely
        unaffected.
        """
        self._is_snowflake = (
            compiler is not None and compiler.dialect.name == DIALECT_NAME
        )
        super()._init_global_attributes(statement, compiler, **kw)

    def _join_determine_implicit_left_side(
        self, entities_collection: Any, left: Any, right: Any, onclause: Any
    ) -> Any:
        if not self._is_snowflake:
            return super()._join_determine_implicit_left_side(
                entities_collection, left, right, onclause
            )

        r_info = inspect(right)

        replace_from_obj_index = use_entity_index = None

        if self.from_clauses:
            # we have a list of FROMs already.  So by definition this
            # join has to connect to one of those FROMs.

            # handle Snowflake BCR bcr-1057
            indexes = _find_left_clause_to_join_from(
                self.from_clauses, r_info.selectable, onclause
            )

            if len(indexes) == 1:
                replace_from_obj_index = indexes[0]
                left = self.from_clauses[replace_from_obj_index]
            elif len(indexes) > 1:
                raise sa_exc.InvalidRequestError(
                    "Can't determine which FROM clause to join "
                    "from, there are multiple FROMS which can "
                    "join to this entity. Please use the .select_from() "
                    "method to establish an explicit left side, as well as "
                    "providing an explicit ON clause if not present already "
                    "to help resolve the ambiguity."
                )
            else:
                raise sa_exc.InvalidRequestError(
                    "Don't know how to join to %r. "
                    "Please use the .select_from() "
                    "method to establish an explicit left side, as well as "
                    "providing an explicit ON clause if not present already "
                    "to help resolve the ambiguity." % (right,)
                )

        elif entities_collection:
            # we have no explicit FROMs, so the implicit left has to
            # come from our list of entities.

            potential = {}
            for entity_index, ent in enumerate(entities_collection):
                entity = ent.entity_zero_or_selectable
                if entity is None:
                    continue
                ent_info = inspect(entity)
                if ent_info is r_info:  # left and right are the same, skip
                    continue

                # by using a dictionary with the selectables as keys this
                # de-duplicates those selectables as occurs when the query is
                # against a series of columns from the same selectable
                if isinstance(ent, context._MapperEntity):
                    potential[ent.selectable] = (entity_index, entity)
                else:
                    potential[ent_info.selectable] = (None, entity)  # type: ignore[assignment]

            all_clauses = list(potential.keys())
            # handle Snowflake BCR bcr-1057
            indexes = _find_left_clause_to_join_from(
                all_clauses, r_info.selectable, onclause
            )

            if len(indexes) == 1:
                use_entity_index, left = potential[all_clauses[indexes[0]]]
            elif len(indexes) > 1:
                raise sa_exc.InvalidRequestError(
                    "Can't determine which FROM clause to join "
                    "from, there are multiple FROMS which can "
                    "join to this entity. Please use the .select_from() "
                    "method to establish an explicit left side, as well as "
                    "providing an explicit ON clause if not present already "
                    "to help resolve the ambiguity."
                )
            else:
                raise sa_exc.InvalidRequestError(
                    "Don't know how to join to %r. "
                    "Please use the .select_from() "
                    "method to establish an explicit left side, as well as "
                    "providing an explicit ON clause if not present already "
                    "to help resolve the ambiguity." % (right,)
                )
        else:
            raise sa_exc.InvalidRequestError(
                "No entities to join from; please use "
                "select_from() to establish the left "
                "entity/selectable of this join"
            )

        return left, replace_from_obj_index, use_entity_index

    def _join_left_to_right(
        self,
        entities_collection: Any,
        left: Any,
        right: Any,
        onclause: Any,
        prop: Any,
        outerjoin: Any,
        full: Any,
    ) -> Any:
        if not self._is_snowflake:
            return super()._join_left_to_right(
                entities_collection, left, right, onclause, prop, outerjoin, full
            )

        if left is None:
            # left not given (e.g. no relationship object/name specified)
            # figure out the best "left" side based on our existing froms /
            # entities
            assert prop is None
            (
                left,
                replace_from_obj_index,
                use_entity_index,
            ) = self._join_determine_implicit_left_side(
                entities_collection, left, right, onclause
            )
        else:
            # left is given via a relationship/name, or as explicit left side.
            # Determine where in our
            # "froms" list it should be spliced/appended as well as what
            # existing entity it corresponds to.
            (
                replace_from_obj_index,
                use_entity_index,
            ) = self._join_place_explicit_left_side(entities_collection, left)

        if left is right:
            raise sa_exc.InvalidRequestError(
                "Can't construct a join from %s to %s, they "
                "are the same entity" % (left, right)
            )

        # the right side as given often needs to be adapted.  additionally
        # a lot of things can be wrong with it.  handle all that and
        # get back the new effective "right" side

        r_info, right, onclause = self._join_check_and_adapt_right_side(
            left, right, onclause, prop
        )

        if not r_info.is_selectable:
            extra_criteria = self._get_extra_criteria(r_info)
        else:
            extra_criteria = ()

        if replace_from_obj_index is not None:
            # splice into an existing element in the
            # self._from_obj list
            left_clause = self.from_clauses[replace_from_obj_index]

            self.from_clauses = (
                self.from_clauses[:replace_from_obj_index]
                + [
                    _Snowflake_ORMJoin(  # handle Snowflake BCR bcr-1057
                        left_clause,
                        right,
                        onclause,
                        isouter=outerjoin,
                        full=full,
                        _extra_criteria=extra_criteria,
                    )
                ]
                + self.from_clauses[replace_from_obj_index + 1 :]
            )
        else:
            # add a new element to the self._from_obj list
            if use_entity_index is not None:
                # make use of _MapperEntity selectable, which is usually
                # entity_zero.selectable, but if with_polymorphic() were used
                # might be distinct
                assert isinstance(entities_collection[use_entity_index], _MapperEntity)
                left_clause = entities_collection[use_entity_index].selectable
            else:
                left_clause = left

            self.from_clauses = self.from_clauses + [
                _Snowflake_ORMJoin(  # handle Snowflake BCR bcr-1057
                    left_clause,
                    r_info,
                    onclause,
                    isouter=outerjoin,
                    full=full,
                    _extra_criteria=extra_criteria,
                )
            ]


class SnowflakeIdentifierPreparer(compiler.IdentifierPreparer):
    reserved_words = {x.lower() for x in RESERVED_WORDS}
    illegal_initial_characters = ILLEGAL_INITIAL_CHARACTERS  # type: ignore[assignment]
    illegal_identifiers = ILLEGAL_IDENTIFIERS

    def __init__(self, dialect: Dialect, **kw: Any) -> None:
        quote = '"'

        super().__init__(dialect, initial_quote=quote, escape_quote=quote)

    def _safe_quote(self, ident):
        """Quote ``ident`` per dialect rules, but never emit an unsafe value raw.

        ``IdentifierPreparer.quote`` honours ``quoted_name(..., quote=False)``
        by returning the value verbatim.  In an identifier/schema position that
        is a quoting concern (SNOW-3649808): an application that wraps a
        user-derived identifier in ``quote=False`` would splat it unquoted into
        the compiled statement.  We override only that case — when quote=False
        but the value is *structurally* unsafe — while leaving legal bare
        identifiers (the documented quote=False idiom, including upper-case
        ones Snowflake folds) untouched.
        """
        if getattr(ident, "quote", None) is False and self._is_unsafe_unquoted(ident):
            return self.quote_identifier(ident)
        return self.quote(ident)

    @property
    def _identifier_cfg(self) -> dict:
        """Config bundle passed to the pure identifier predicates in util.py.

        Bundles the dialect-specific data the predicates need (reserved words,
        illegal-identifier sets, legal-character regex) so call sites stay terse.
        """
        return {
            "reserved_words": self.reserved_words,
            "illegal_identifiers": self.illegal_identifiers,
            "illegal_initial_characters": self.illegal_initial_characters,
            "legal_characters": self.legal_characters,
        }

    def _is_unsafe_unquoted(self, value: str) -> bool:
        """Return True if emitting ``value`` unquoted could alter SQL structure.

        Mirrors :meth:`_requires_quotes` but omits the case-only clause: an
        upper/mixed-case identifier is harmless emitted bare (Snowflake folds
        it), whereas whitespace, quotes, dots, parentheses, semicolons, etc. are
        what require quoting.  Used to neutralise risky values while still
        preserving the historical bare rendering of legal identifiers.

        Structural-only form of ``util.requires_quotes`` (``include_case=False``);
        the dialect config is supplied via ``_identifier_cfg``.
        """
        return requires_quotes(value, include_case=False, **self._identifier_cfg)

    def quote_identifier_if_unsafe(self, value: str) -> str:
        """Quote each dot-separated part of ``value`` only when it is unsafe.

        Used for custom-command identifiers (stage name/namespace, format_name,
        file_format) that historically render bare and must keep doing so for
        legal identifiers — including upper-case ones — while neutralising any
        part that contains SQL metacharacters (SNOW-3649881 / SNOW-3649858).
        """
        return ".".join(
            self.quote_identifier(p) if self._is_unsafe_unquoted(p) else str(p)
            for p in self._split_schema_by_dot(value)
            if p is not None
        )

    def _quote_free_identifiers(self, *ids: str) -> tuple[str, ...]:
        """
        Identifier-quote any number of strings, quoting whenever the value
        requires it.  Unlike a bare ``quote()`` this refuses to emit an unsafe
        ``quote=False`` identifier verbatim (see :meth:`_safe_quote`).
        """
        return tuple(self._safe_quote(i) for i in ids if i is not None)

    def quote_schema(self, schema: str, force: bool | None = None) -> str:
        """
        Split schema by a dot and merge with required quotes
        """
        # SA 2.0 schema-translate tokens arrive as
        # ``quoted_name("__[SCHEMA_<key>]", quote=False)``.  _safe_quote
        # (used inside _quote_free_identifiers) overrides quote=False when
        # the value contains unsafe characters — but the bracket characters
        # in SA's internal token are safe as-is; quoting them
        # destroys the token and breaks SA's post-compile substitution.
        # Return the token string as-is so SA can resolve it normally.
        if getattr(schema, "quote", None) is False and str(schema).startswith(
            "__[SCHEMA_"
        ):
            return str(schema)
        idents = self._split_schema_by_dot(schema)
        return ".".join(self._quote_free_identifiers(*idents))

    def format_label(self, label: Label[Any], name: str | None = None) -> str:
        n = name or label.name
        s = n.replace(self.escape_quote, "")

        if not isinstance(n, quoted_name) or n.quote is None:
            return self.quote(s)
        if n.quote:
            return self.quote_identifier(s)
        # n.quote is False: previously returned ``s`` verbatim, which let an
        # application that wrapped a user-supplied alias in
        # ``quoted_name(alias, quote=False)`` could emit arbitrary SQL into the
        # projection list (SNOW-3649824).  _safe_quote encodes the rule:
        # honour quote=False for legal bare identifiers, force-quote if unsafe.
        return self._safe_quote(s)

    def _requires_quotes(self, value: str) -> bool:
        """Return True if the given identifier requires quoting.

        Thin wrapper over ``util.requires_quotes`` (structural triggers plus the
        case-only clause).
        """
        return requires_quotes(value, **self._identifier_cfg)

    def _split_schema_by_dot(self, schema: str) -> list[str]:
        # Scan the raw string into ``(value, was_quoted)`` parts; the pure
        # scanner lives in util.split_identifier_parts so it can be unit-tested
        # without a preparer.
        ret = split_identifier_parts(schema)

        # Parts found inside "..." get ``quote=True`` only when the dialect
        # was constructed with ``case_sensitive_identifiers=True``.  Without
        # that opt-in we fall back to the input schema's ``.quote`` attribute
        # (``None`` for a plain str) so the preparer's ``_requires_quotes``
        # heuristic keeps its pre-existing behaviour — avoids a silent BCR
        # for users who pass ``'"myschema"'`` and previously saw the inner
        # quotes stripped by the heuristic.
        schema_quote = getattr(schema, "quote", None)
        case_sensitive = getattr(self.dialect, "_case_sensitive_identifiers", False)
        return [
            quoted_name(
                value,
                quote=True if (was_quoted and case_sensitive) else schema_quote,
            )
            for value, was_quoted in ret
        ]

    def _split_idents(self, *idents) -> list:
        """Split each non-None identifier on its unquoted dots and concatenate
        the parts; the all-None / empty case yields ``[]``."""
        return reduce(
            operator.add,
            [self._split_schema_by_dot(i) for i in idents if i is not None],
            [],
        )


def _render_storage_credentials(credentials_used, deterministic: bool = False) -> str:
    """Render a ``CREDENTIALS=(...)`` clause with escaped literal values.

    Credential values (SAS tokens, secret keys, KMS ids, ...) are
    caller-supplied and embedded in single-quoted literals, so each is escaped
    to neutralise single-quote / backslash sequences (SNOW-3649816).  Keys come
    from the closed set defined by the bucket helpers and are emitted as-is.
    """
    items = list(credentials_used.items())
    if deterministic:
        items.sort(key=operator.itemgetter(0))
    return "CREDENTIALS=({})".format(
        " ".join(f"{n}='{escape_string_literal_interior(str(v))}'" for n, v in items)
    )


def _render_storage_encryption(encryption_used, deterministic: bool = False) -> str:
    """Render an ``ENCRYPTION=(...)`` clause with escaped literal values."""
    items = list(encryption_used.items())
    if deterministic:
        items.sort(key=operator.itemgetter(0))
    return "ENCRYPTION=({})".format(
        " ".join(
            (
                f"{n}='{escape_string_literal_interior(str(v))}'"
                if isinstance(v, str)
                else f"{n}={v}"
            )
            for n, v in items
        )
    )


def _render_storage_uri(container, *, strict: bool = False) -> str:
    """Return the escaped, single-quoted storage location literal for a container.

    The bucket/path/account components originate from caller-supplied URIs
    (``*.from_uri``), so the assembled body is escaped before being wrapped in
    quotes — a single-quote in any component would otherwise escape the
    location literal (SNOW-3649816 / SNOW-3649858).

    When *strict* is ``True``, an ``AzureContainer`` without an explicit
    ``endpoint`` is rejected so the commercial ``.blob.core.windows.net``
    default is never emitted (SNOW-4248737).
    """
    if isinstance(container, AWSBucket):
        body = "s3://{}{}".format(
            container.bucket, f"/{container.path}" if container.path else ""
        )
    elif isinstance(container, AzureContainer):
        if strict and not container.endpoint:
            raise sa_exc.CompileError(
                "Strict host-name mode is enabled but no explicit Azure Blob "
                "endpoint was provided for AzureContainer.  Supply "
                "endpoint='blob.example.com' (or the appropriate "
                "endpoint) to avoid the .blob.core.windows.net commercial default."
            )
        blob_endpoint = container.endpoint or "blob.core.windows.net"
        body = "azure://{}.{}/{}{}".format(
            container.account,
            blob_endpoint,
            container.container,
            f"/{container.path}" if container.path else "",
        )
    elif isinstance(container, GCSBucket):
        body = "gcs://{}{}".format(
            container.bucket, f"/{container.path}" if container.path else ""
        )
    else:
        raise TypeError(
            f"Unsupported cloud storage location: {type(container).__name__}"
        )
    return f"'{escape_string_literal_interior(body)}'"


# A stage path is safe to emit bare (unquoted) only when every character is
# part of a normal path prefix.  Anything else — most importantly whitespace,
# quotes, parentheses, semicolons and ``=`` — could terminate the bare stage
# reference, so such paths are single-quoted.
_SAFE_STAGE_PATH = re.compile(r"^[A-Za-z0-9_./\-]*$")


def _render_stage_reference(prefix: str, path: str) -> str:
    """Render ``@<prefix><path>`` so the path cannot break out.

    A path made up solely of ordinary path characters (and free of the ``--``
    comment sequence) keeps its historical bare rendering.  Otherwise the
    whole stage reference is emitted as a single-quoted, escaped string
    literal, which Snowflake accepts anywhere a bare stage reference is
    accepted (COPY INTO source/target and staged-data SELECT), so the path
    cannot alter the surrounding statement (CWE-89, SNOW-4134196).
    """
    reference = f"@{prefix}{path}"
    if _SAFE_STAGE_PATH.match(path) and "--" not in path:
        return reference
    return f"'{escape_string_literal_interior(reference)}'"


class SnowflakeCompiler(compiler.SQLCompiler):
    # Narrow the SA-inherited attribute to our subclass (Snowflake-specific
    # preparer helpers used in the COPY/stage visitors below).
    preparer: SnowflakeIdentifierPreparer

    def visit_sequence(self, sequence: Sequence, **kw: Any) -> str:
        return self.dialect.identifier_preparer.format_sequence(sequence) + ".nextval"

    def visit_frame_clause(self, frameclause: Any, **kw: Any) -> str:
        """Render ROWS/RANGE bounds as inline literals (SQLAlchemy 2.1).

        Snowflake's pyformat ``%(name)s`` collides with ``%`` modulo, and the
        service requires constants here. This covers 2.1 ``FrameClause``
        bounds too: numbers render as-is, ``timedelta`` as
        ``INTERVAL '...'`` (via the dialect's Interval colspec).
        """
        kw["literal_execute"] = True
        return super().visit_frame_clause(frameclause, **kw)  # type: ignore[misc,unused-ignore]

    def _format_frame_clause(self, range_: Any, **kw: Any) -> str:
        """Render ROWS/RANGE bounds as inline integer literals (SQLAlchemy 2.0).

        SQLAlchemy 2.0 compiles frames here; 2.1 uses ``visit_frame_clause``.
        """
        kw["literal_execute"] = True
        format_frame = getattr(compiler.SQLCompiler, "_format_frame_clause", None)
        if format_frame is None:
            raise NotImplementedError(
                "Window frame compilation requires SQLAlchemy 2.0 _format_frame_clause"
            )
        return format_frame(self, range_, **kw)

    def visit_now_func(self, now: functions.GenericFunction, **kw: Any) -> str:
        return "CURRENT_TIMESTAMP"

    def visit_collation(self, element: Any, **kw: Any) -> str:
        """Render a collation as a single-quoted Snowflake string literal.

        Snowflake expects the collation specification as a single-quoted
        string literal (e.g. ``COLLATE 'en-ci'``), not the double-quoted
        identifier produced by SQLAlchemy's default preparer.
        """
        collation = element.collation.replace("'", "''")
        return f"'{collation}'"

    def visit_sysdate_func(self, sysdate: functions.GenericFunction, **kw: Any) -> str:
        return "SYSDATE()"

    def visit_json_getitem_op_binary(
        self, binary: BinaryExpression, operator: Any, **kw: Any
    ) -> str:
        """Render subscript access on semi-structured columns.

        Enables ``col["key"]`` / ``col[index]`` on ``VARIANT`` / ``OBJECT`` /
        ``ARRAY`` / ``MAP`` columns, compiling to Snowflake's native bracket
        accessor (e.g. ``col['key']``, ``col[0]``). Nested access chains
        (``col["a"]["b"]``) compose because the result is itself indexable.
        """
        return (
            self.process(binary.left, **kw)
            + "["
            + self.process(binary.right, **kw)
            + "]"
        )

    def _insert_targets_semi_structured(self, insert_stmt: Any) -> bool:
        """Whether the INSERT writes to a semi-structured column.

        Such columns (including typed MAP / ARRAY / OBJECT) have a
        ``PARSE_JSON``-wrapped value (see
        ``_SemiStructuredJSONMixin.bind_expression``); Snowflake rejects
        functions in a ``VALUES`` clause, so those inserts must be rendered as
        ``INSERT ... SELECT`` instead.
        """

        def _is_semi(name_or_col: Any) -> bool:
            if isinstance(name_or_col, str):
                if name_or_col not in table.c:
                    return False
                col = table.c[name_or_col]
            else:
                col = name_or_col
            return isinstance(getattr(col, "type", None), _SemiStructuredJSONMixin)

        table = insert_stmt.table
        values = getattr(insert_stmt, "_values", None)
        if values:
            if any(_is_semi(key) for key in values.keys()):
                return True
        multi_values = getattr(insert_stmt, "_multi_values", None)
        if multi_values:
            # Every row in a multi-values insert shares the same column keys, so
            # inspecting the first non-empty row is enough (avoids O(rows x cols)).
            for param_list in multi_values:
                if param_list and any(_is_semi(key) for key in param_list[0].keys()):
                    return True
        if self.column_keys:
            if any(_is_semi(key) for key in self.column_keys):
                return True
        return False

    def visit_insert(
        self,
        insert_stmt: Any,
        visited_bindparam: Any = None,
        visiting_cte: Any = None,
        **kw: Any,
    ) -> str:
        # Only intervene when structured-type JSON is enabled AND the statement
        # writes a semi-structured column via a VALUES clause. ``INSERT FROM
        # SELECT`` already renders as a SELECT (PARSE_JSON is valid there), and
        # everything else is left to the base compiler unchanged.
        if (
            not getattr(self.dialect, "_enable_structured_type_json", False)
            or insert_stmt.select is not None
            or not self._insert_targets_semi_structured(insert_stmt)
        ):
            return super().visit_insert(
                insert_stmt,
                visited_bindparam=visited_bindparam,
                visiting_cte=visiting_cte,
                **kw,
            )
        return self._render_insert_from_values_select(
            insert_stmt, visiting_cte=visiting_cte, **kw
        )

    def _render_insert_from_values_select(
        self, insert_stmt: Any, visiting_cte: Any = None, **kw: Any
    ) -> str:
        """Render ``INSERT INTO t (cols) SELECT ...`` for semi-structured writes.

        Multi-row ``values([...])`` becomes ``SELECT ... UNION ALL SELECT ...``.
        Mirrors the crud-param setup of the base ``visit_insert`` but emits a
        SELECT source so the ``PARSE_JSON(...)`` value expressions are valid.
        """
        compile_state = insert_stmt._compile_state_factory(insert_stmt, self, **kw)
        insert_stmt = compile_state.statement

        if insert_stmt._returning or self.implicit_returning:
            raise NotImplementedError(
                "RETURNING is not supported for INSERT into semi-structured "
                "columns (VARIANT/OBJECT/ARRAY) with enable_structured_type_json."
            )

        toplevel = not self.stack
        if toplevel:
            self.isinsert = True
            if not self.dml_compile_state:
                self.dml_compile_state = compile_state
            if not self.compile_state:
                self.compile_state = compile_state

        self.stack.append(
            {
                "correlate_froms": set(),
                "asfrom_froms": set(),
                "selectable": insert_stmt,
            }
        )

        # positional dialects (e.g. qmark) count VALUES binds; mirror base.
        if self.positional and visiting_cte is None:
            visited_bindparam: Any = []
        else:
            visited_bindparam = None

        crud_params_struct = crud._get_crud_params(
            self,
            insert_stmt,
            compile_state,
            toplevel,
            visited_bindparam=visited_bindparam,
            **kw,
        )
        crud_params_single = crud_params_struct.single_params

        preparer = self.preparer
        text = "INSERT "
        if insert_stmt._prefixes:
            text += self._generate_prefixes(insert_stmt, insert_stmt._prefixes, **kw)
        text += "INTO "
        table_text = preparer.format_table(insert_stmt.table)
        if insert_stmt._hints:
            _, table_text = self._setup_crud_hints(insert_stmt, table_text)
        text += table_text

        text += " (%s)" % ", ".join([expr for _, expr, _, _ in crud_params_single])

        if compile_state._has_multi_parameters:
            selects = [
                "SELECT %s" % ", ".join(value for _, _, value, _ in crud_param_set)
                for crud_param_set in crud_params_struct.all_multi_params
            ]
            text += " " + " UNION ALL ".join(selects)
        else:
            text += " SELECT %s" % ", ".join(
                value for _, _, value, _ in crud_params_single
            )

        self.stack.pop(-1)
        return text

    def visit_merge_into(self, merge_into: MergeInto, **kw: Any) -> str:
        clauses = " ".join(
            clause._compiler_dispatch(self, **kw) for clause in merge_into.clauses
        )
        target = merge_into.target._compiler_dispatch(self, asfrom=True, **kw)
        source = merge_into.source._compiler_dispatch(self, asfrom=True, **kw)
        on = merge_into.on._compiler_dispatch(self, **kw)
        return f"MERGE INTO {target} USING {source} ON {on}" + (
            " " + clauses if clauses else ""
        )

    def visit_merge_into_clause(
        self, merge_into_clause: MergeInto.clause, **kw: Any
    ) -> str:
        case_predicate = (
            f" AND {str(merge_into_clause.predicate._compiler_dispatch(self, **kw))}"
            if merge_into_clause.predicate is not None
            else ""
        )
        sets: Any  # declared Any to accommodate zip-tuple and str assignments
        if merge_into_clause.command == "INSERT":
            sets, sets_tos = zip(*merge_into_clause.set.items(), strict=True)
            sets, sets_tos = list(sets), list(sets_tos)  # type: ignore[assignment]
            if kw.get("deterministic", False):
                sets, sets_tos = zip(
                    *sorted(merge_into_clause.set.items(), key=operator.itemgetter(0)),
                    strict=True,
                )
            return "WHEN NOT MATCHED{} THEN {} ({}) VALUES ({})".format(
                case_predicate,
                merge_into_clause.command,
                # Column keys come straight from clause.values(**kwargs) with no
                # resolution against the target table, so an application driving
                # the column set from external input could emit unintended SQL here
                # (SNOW-3649763).  Identifier-quote each key.
                ", ".join(self.preparer.quote(s) for s in sets),
                ", ".join(map(lambda e: e._compiler_dispatch(self, **kw), sets_tos)),
            )
        else:
            set_list = list(merge_into_clause.set.items())
            if kw.get("deterministic", False):
                set_list.sort(key=operator.itemgetter(0))
            sets = (
                ", ".join(
                    [
                        # Same untrusted-key source as the INSERT branch above
                        # (SNOW-3649763); quote the assignment target.
                        f"{self.preparer.quote(set[0])} = "
                        f"{set[1]._compiler_dispatch(self, **kw)}"
                        for set in set_list
                    ]
                )
                if merge_into_clause.set
                else ""
            )
            return "WHEN MATCHED{} THEN {}{}".format(
                case_predicate,
                merge_into_clause.command,
                " SET %s" % sets if merge_into_clause.set else "",
            )

    def visit_insert_multi(self, insert_all: InsertMulti, **kw: Any) -> str:
        clauses = []
        for condition, table, columns, values in insert_all.clauses:
            clauses.append(
                (
                    f"WHEN {condition._compiler_dispatch(self, include_table=False, **kw)} THEN "
                    if condition is not None
                    else ""
                )
                + f"INTO {table._compiler_dispatch(self, asfrom=True, **kw)}"
                + (
                    f" ({', '.join(c._compiler_dispatch(self, include_table=False, **kw) for c in columns)})"
                    if columns
                    else ""
                )
                + (
                    f" VALUES ({', '.join(v._compiler_dispatch(self, include_table=False, render_label_as_label=v, **kw) for v in values)})"
                    if values
                    else ""
                )
            )

        if insert_all.else__:
            else_ = (
                f" ELSE INTO {insert_all.else__[0]._compiler_dispatch(self, asfrom=True, **kw)}"
                + (
                    f" ({', '.join(c._compiler_dispatch(self, include_table=False, **kw) for c in insert_all.else__[1])})"
                    if insert_all.else__[1]
                    else ""
                )
                + (
                    f" VALUES ({', '.join(v._compiler_dispatch(self, include_table=False, render_label_as_label=v, **kw) for v in insert_all.else__[2])})"
                    if insert_all.else__[2]
                    else ""
                )
            )
        else:
            else_ = ""
        overwrite = " OVERWRITE" if insert_all.overwrite else ""
        condition = "FIRST" if insert_all.is_conditional and insert_all.first else "ALL"
        source = insert_all.source._compiler_dispatch(self, asfrom=True, **kw)
        return f"INSERT{overwrite} {condition} {' '.join(clauses)}{else_} {source}"

    def visit_copy_into(self, copy_into: CopyInto, **kw: Any) -> str:
        if hasattr(copy_into, "formatter") and copy_into.formatter is not None:
            formatter = copy_into.formatter._compiler_dispatch(self, **kw)
        else:
            formatter = ""
        into = copy_into.into._compiler_dispatch(self, asfrom=True, **kw)
        from_ = None
        if isinstance(copy_into.from_, Table):
            from_ = copy_into.from_.name
        elif isinstance(copy_into.from_, (CloudStorageLocation, ExternalStage)):
            from_ = copy_into.from_._compiler_dispatch(self, **kw)
        # everything else (selects, etc.)
        else:
            from_ = f"({copy_into.from_._compiler_dispatch(self, **kw)})"

        partition_by_value = None
        if isinstance(copy_into.partition_by, (BindParameter, Executable)):
            partition_by_value = copy_into.partition_by.compile(  # type: ignore[union-attr]
                compile_kwargs={"literal_binds": True}
            )
        elif copy_into.partition_by is not None:
            partition_by_value = copy_into.partition_by

        partition_by = (
            f"PARTITION BY {partition_by_value}"
            if partition_by_value is not None and partition_by_value != ""
            else ""
        )

        credentials, encryption = "", ""
        if isinstance(into, tuple):
            into, credentials, encryption = into
        elif isinstance(from_, tuple):
            from_, credentials, encryption = from_
        options_list = list(copy_into.copy_options.items())
        if kw.get("deterministic", False):
            options_list.sort(key=operator.itemgetter(0))
        options = (
            (
                " ".join(
                    [
                        "{} = {}".format(
                            n,
                            (
                                v._compiler_dispatch(self, **kw)
                                if getattr(v, "compiler_dispatch", False)
                                else str(v)
                            ),
                        )
                        for n, v in options_list
                    ]
                )
            )
            if copy_into.copy_options
            else ""
        )
        if credentials:
            options += f" {credentials}"
        if encryption:
            options += f" {encryption}"
        return f"COPY INTO {into} FROM {' '.join([from_, partition_by, formatter, options])}"

    def visit_copy_formatter(self, formatter: CopyFormatter, **kw: Any) -> str:
        options_list = list(formatter.options.items())
        if kw.get("deterministic", False):
            options_list.sort(key=operator.itemgetter(0))
        if "format_name" in formatter.options:
            # format_name is a (possibly schema-qualified) identifier supplied
            # by the caller; quote any unsafe part so it cannot alter the COPY
            # options / SQL while keeping normal names bare (SNOW-3649881).
            format_name = self.preparer.quote_identifier_if_unsafe(
                formatter.options["format_name"]
            )
            return f"FILE_FORMAT=(format_name = {format_name})"
        return "FILE_FORMAT=(TYPE={}{})".format(
            formatter.file_format,
            (
                " "
                + " ".join(
                    [
                        "{}={}".format(
                            name,
                            (
                                value._compiler_dispatch(self, **kw)
                                if hasattr(value, "_compiler_dispatch")
                                else formatter.value_repr(name, value)
                            ),
                        )
                        for name, value in options_list
                    ]
                )
                if formatter.options
                else ""
            ),
        )

    def visit_aws_bucket(
        self, aws_bucket: AWSBucket, **kw: Any
    ) -> tuple[str, str, str]:
        deterministic = kw.get("deterministic", False)
        return (
            _render_storage_uri(aws_bucket),
            (
                _render_storage_credentials(aws_bucket.credentials_used, deterministic)
                if aws_bucket.credentials_used
                else ""
            ),
            (
                _render_storage_encryption(aws_bucket.encryption_used, deterministic)
                if aws_bucket.encryption_used
                else ""
            ),
        )

    def visit_azure_container(
        self, azure_container: AzureContainer, **kw: Any
    ) -> tuple[str, str, str]:
        """Compile an :class:`AzureContainer` into a ``(uri, credentials, encryption)`` triple.

        In strict host-name mode, an ``AzureContainer`` without an explicit
        ``endpoint`` is rejected at compile time so the commercial
        ``.blob.core.windows.net`` default is never emitted (SNOW-4248737).
        """
        strict = getattr(self.dialect, "strict_host_names", False)
        deterministic = kw.get("deterministic", False)
        return (
            _render_storage_uri(azure_container, strict=strict),
            (
                _render_storage_credentials(
                    azure_container.credentials_used, deterministic
                )
                if azure_container.credentials_used
                else ""
            ),
            (
                _render_storage_encryption(
                    azure_container.encryption_used, deterministic
                )
                if azure_container.encryption_used
                else ""
            ),
        )

    def visit_gcs_bucket(
        self, gcs_bucket: GCSBucket, **kw: Any
    ) -> tuple[str, str, str]:
        deterministic = kw.get("deterministic", False)
        return (
            _render_storage_uri(gcs_bucket),
            "",
            (
                _render_storage_encryption(gcs_bucket.encryption_used, deterministic)
                if gcs_bucket.encryption_used
                else ""
            ),
        )

    def visit_external_stage(self, external_stage: ExternalStage, **kw: Any) -> str:
        """Render a stage reference as ``@<namespace>.<name>[/<path>]``.

        The ``<namespace>.<name>`` prefix and the optional ``file_format``
        object name are identifier-quoted when required, consistently with
        CREATE STAGE, so the reference is always well-formed.  The trailing
        path is a stage path rather than an identifier, so it is rendered by
        :func:`_render_stage_reference`: ordinary bare-path values keep their
        historical rendering, while a path containing anything outside the safe
        bare-path character set turns the whole ``@<stage>[/<path>]`` reference
        into an escaped, single-quoted stage location, which Snowflake accepts
        wherever a bare reference is accepted (CWE-89, SNOW-4134196).
        """
        prefix = self.preparer.quote_identifier_if_unsafe(
            f"{external_stage.namespace}{external_stage.name}"
        )
        stage_reference = _render_stage_reference(prefix, external_stage.path)
        if external_stage.file_format is None:
            return stage_reference
        file_format = self.preparer.quote_identifier_if_unsafe(
            external_stage.file_format
        )
        return f"{stage_reference} (file_format => {file_format})"

    def limit_clause(self, select: Select, **kw: Any) -> str:
        # Replica of base SQLCompiler, but with `LIMIT NULL` instead of `LIMIT -1`
        text = ""
        if select._limit_clause is not None:
            text += "\n LIMIT " + self.process(select._limit_clause, **kw)
        if select._offset_clause is not None:
            if select._limit_clause is None:
                text += "\n LIMIT NULL"
            text += " OFFSET " + self.process(select._offset_clause, **kw)
        return text

    def delete_extra_from_clause(
        self,
        delete_stmt: Any,
        from_table: Any,
        extra_froms: Any,
        from_hints: Any,
        **kw: Any,
    ) -> str:
        # SQLAlchemy 2.1 ``Delete.using(target.join(...))`` puts the target
        # itself in USING; Snowflake rejects that ("duplicate alias").
        # ``surface_selectables_only`` does not descend into subqueries, and an
        # alias of the target is a different selectable, so both stay allowed.
        if any(
            from_table in elem._cloned_set
            for extra_from in extra_froms
            for elem in sql_util.surface_selectables_only(extra_from)
        ):
            raise sa_exc.CompileError(
                "Snowflake does not allow the DELETE target table inside "
                "DELETE ... USING (duplicate alias). Join an alias of the target "
                "and correlate on a key, e.g. u2 = users.alias(); "
                "delete(users).using(u2.outerjoin(addresses, ...))"
                ".where(users.c.id == u2.c.id, ...), or use a NOT EXISTS subquery."
            )
        return "USING " + ", ".join(
            t._compiler_dispatch(self, asfrom=True, fromhints=from_hints, **kw)
            for t in extra_froms
        )

    def update_from_clause(
        self,
        update_stmt: Any,
        from_table: Any,
        extra_froms: Any,
        from_hints: Any,
        **kw: Any,
    ):
        return "FROM " + ", ".join(
            t._compiler_dispatch(self, asfrom=True, fromhints=from_hints, **kw)
            for t in extra_froms
        )

    def _get_regexp_args(
        self, binary: BinaryExpression[Any], kw: dict[str, Any]
    ) -> tuple[str, str, str | None]:
        string = self.process(binary.left, **kw)
        pattern = self.process(binary.right, **kw)
        flags = binary.modifiers["flags"]
        if flags is not None:
            flags = self.render_literal_value(flags, sqltypes.STRINGTYPE)
        return string, pattern, flags

    def visit_regexp_match_op_binary(
        self, binary: BinaryExpression[Any], operator: OperatorType, **kw: Any
    ) -> str:
        string, pattern, flags = self._get_regexp_args(binary, kw)
        if flags is None:
            return f"REGEXP_LIKE({string}, {pattern})"
        else:
            return f"REGEXP_LIKE({string}, {pattern}, {flags})"

    def visit_regexp_replace_op_binary(
        self, binary: BinaryExpression[Any], operator: OperatorType, **kw: Any
    ) -> str:
        string, pattern, flags = self._get_regexp_args(binary, kw)
        try:
            replacement = self.process(binary.modifiers["replacement"], **kw)
        except KeyError:
            # in sqlalchemy 1.4.49, the internal structure of the expression is changed
            # that binary.modifiers doesn't have "replacement":
            # https://docs.sqlalchemy.org/en/20/changelog/changelog_14.html#change-1.4.49
            return f"REGEXP_REPLACE({string}, {pattern}{'' if flags is None else f', {flags}'})"

        if flags is None:
            return f"REGEXP_REPLACE({string}, {pattern}, {replacement})"
        else:
            return f"REGEXP_REPLACE({string}, {pattern}, {replacement}, {flags})"

    def visit_not_regexp_match_op_binary(
        self, binary: BinaryExpression[Any], operator: OperatorType, **kw: Any
    ) -> str:
        return f"NOT {self.visit_regexp_match_op_binary(binary, operator, **kw)}"

    def visit_ilike_op_binary(
        self, binary: BinaryExpression[Any], operator: OperatorType, **kw: Any
    ) -> str:
        return self._render_ilike(binary, negate=False, **kw)

    def visit_not_ilike_op_binary(
        self, binary: BinaryExpression[Any], operator: OperatorType, **kw: Any
    ) -> str:
        return self._render_ilike(binary, negate=True, **kw)

    def _render_ilike(
        self, binary: BinaryExpression[Any], negate: bool = False, **kw: Any
    ) -> str:
        left = binary.left._compiler_dispatch(self, **kw)
        right = binary.right._compiler_dispatch(self, **kw)
        escape = binary.modifiers.get("escape")
        escape_clause = (
            " ESCAPE " + self.render_literal_value(escape, sqltypes.STRINGTYPE)
            if escape is not None
            else ""
        )
        operator = "NOT ILIKE" if negate else "ILIKE"
        return f"{left} {operator} {right}{escape_clause}"

    def visit_join(
        self, join: Join, asfrom: bool = False, from_linter: Any = None, **kwargs: Any
    ) -> str:
        if from_linter:
            from_linter.edges.update(
                itertools.product(join.left._from_objects, join.right._from_objects)
            )

        if join.full:
            join_type = " FULL OUTER JOIN "
        elif join.isouter:
            join_type = " LEFT OUTER JOIN "
        else:
            join_type = " JOIN "

        join_statement = (
            join.left._compiler_dispatch(
                self, asfrom=True, from_linter=from_linter, **kwargs
            )
            + join_type
            + join.right._compiler_dispatch(
                self, asfrom=True, from_linter=from_linter, **kwargs
            )
        )

        if join.onclause is None and isinstance(join.right, Lateral):
            # in snowflake, onclause is not accepted for lateral due to BCR change:
            # https://docs.snowflake.com/en/release-notes/bcr-bundles/2023_04/bcr-1057
            # sqlalchemy only allows join with on condition.
            # to adapt to snowflake syntax change,
            # we make the change such that when oncaluse is None and the right part is
            # Lateral, we do not append the on condition
            return join_statement

        return (
            join_statement
            + " ON "
            # TODO: likely need asfrom=True here?
            + join.onclause._compiler_dispatch(self, from_linter=from_linter, **kwargs)  # type: ignore[union-attr]
        )

    def render_literal_value(self, value: Any, type_: TypeEngine[Any]) -> str:
        # escape backslash
        return escape_backslashes(super().render_literal_value(value, type_))


class SnowflakeExecutionContext(default.DefaultExecutionContext):
    INSERT_SQL_RE = re.compile(r"^insert\s+into", flags=re.IGNORECASE)

    def fire_sequence(self, seq: Sequence, type_: TypeEngine[Any]) -> int:
        return self._execute_scalar(
            f"SELECT {self.identifier_preparer.format_sequence(seq)}.nextval",
            type_,
        )

    def should_autocommit_text(self, statement: str) -> re.Match[str] | None:
        return AUTOCOMMIT_REGEXP.match(statement)

    @sa_util.memoized_property
    def should_autocommit(self) -> bool:
        autocommit = self.execution_options.get(
            "autocommit",
            not self.compiled
            and self.statement
            and expression.PARSE_AUTOCOMMIT  # type: ignore[attr-defined]
            or False,
        )

        if autocommit is expression.PARSE_AUTOCOMMIT:  # type: ignore[attr-defined]
            return bool(self.should_autocommit_text(self.unicode_statement))
        else:
            return autocommit and not self.isddl

    def pre_exec(self) -> None:
        if self.compiled and self.identifier_preparer._double_percents:
            # for compiled statements, percent is doubled for escape, we turn on _interpolate_empty_sequences
            _set_connection_interpolate_empty_sequences(self._dbapi_connection, True)

            # if the statement is executemany insert, setting _interpolate_empty_sequences to True is not enough,
            # because executemany pre-processes the param binding and then pass None params to execute so
            # _interpolate_empty_sequences condition not getting met for the command.
            # Therefore, we manually revert the escape percent in the command here
            if self.executemany and self.INSERT_SQL_RE.match(self.statement):
                self.statement = self.statement.replace("%%", "%")
        else:
            # for other cases, do no interpolate empty sequences as "%" is not double escaped
            _set_connection_interpolate_empty_sequences(self._dbapi_connection, False)

    def post_exec(self) -> None:
        if self.compiled and self.identifier_preparer._double_percents:
            # for compiled statements, percent is doubled for escapeafter execution
            # we reset _interpolate_empty_sequences to false which is turned on in pre_exec
            _set_connection_interpolate_empty_sequences(self._dbapi_connection, False)

    @property
    def rowcount(self) -> int:
        return self.cursor.rowcount


# Tracks (table_name, column_name) pairs for which the Identity-on-PK warning
# has already been emitted this session, preventing duplicate output when the
# same table schema is compiled repeatedly (e.g. inside ORM session loops).
_identity_pk_warned: set[tuple[str, str]] = set()


class SnowflakeDDLCompiler(compiler.DDLCompiler):
    # Narrow the SA-inherited attribute to our subclass so its
    # Snowflake-specific helpers (quote_identifier_if_unsafe, …) type-check.
    preparer: SnowflakeIdentifierPreparer

    def denormalize_column_name(self, name: str | None) -> str | None:
        if name is None:
            return None
        if isinstance(name, quoted_name) and name.quote is True:
            # Caller explicitly requested quoting — preserve case by quoting.
            return self.preparer.quote_identifier(name)
        elif name.lower() == name and not self.preparer._requires_quotes(name.lower()):
            # no quote as case insensitive
            return name
        return self.preparer.quote(name)

    def get_column_specification(self, column: Column[Any], **kwargs: Any) -> str:
        """
        Gets Column specifications
        """
        colspec = [
            self.preparer.format_column(column),
            self.dialect.type_compiler.process(column.type, type_expression=column),
        ]

        has_identity = (
            column.identity is not None and self.dialect.supports_identity_columns
        )

        if not column.nullable:
            colspec.append("NOT NULL")

        default = self.get_column_default_string(column)
        if default is not None:
            colspec.append("DEFAULT " + default)

        # TODO: This makes the first INTEGER column AUTOINCREMENT.
        # But the column is not really considered so unless
        # postfetch_lastrowid is enabled. But it is very unlikely to happen...
        if (
            column.table is not None
            and column is column.table._autoincrement_column
            and column.server_default is None
        ):
            if isinstance(column.default, Sequence):
                colspec.append(
                    f"DEFAULT {self.dialect.identifier_preparer.format_sequence(column.default)}.nextval"
                )
            else:
                colspec.append("AUTOINCREMENT")

        if has_identity:
            if column.primary_key:
                key = (column.table.name, column.name)
                if key not in _identity_pk_warned:
                    _identity_pk_warned.add(key)
                    warnings.warn(
                        f"Column '{column.name}' uses Identity() as a primary key. "
                        "Snowflake does not support retrieving the last inserted identity "
                        "value via the Python connector, which will cause a FlushError "
                        "during SQLAlchemy ORM flush operations. "
                        f"Use Sequence() instead: Column('{column.name}', Integer, "
                        "Sequence('seq_name'), primary_key=True)",
                        SnowflakeWarning,
                        stacklevel=2,
                    )
            colspec.append(self.process(column.identity))  # type: ignore[arg-type]

        return " ".join(colspec)

    def handle_cluster_by(self, table: Table) -> str:
        """
        Handles snowflake-specific ``CREATE TABLE ... CLUSTER BY`` syntax.

        Users can specify the `clusterby` property per table
        using the dialect specific syntax.
        For example, to specify a cluster by key you apply the following:

        >>> import sqlalchemy as sa
        >>> from sqlalchemy.schema import CreateTable
        >>> engine = sa.create_engine('snowflake://om1')
        >>> metadata = sa.MetaData()
        >>> user = sa.Table(
        ...     'user',
        ...     metadata,
        ...     sa.Column('id', sa.Integer, primary_key=True),
        ...     sa.Column('name', sa.String),
        ...     snowflake_clusterby=['id', 'name', text("id > 5")]
        ... )
        >>> print(CreateTable(user).compile(engine))
        <BLANKLINE>
        CREATE TABLE "user" (
            id INTEGER NOT NULL AUTOINCREMENT,
            name VARCHAR,
            PRIMARY KEY (id)
        ) CLUSTER BY (id, name, id > 5)
        <BLANKLINE>
        <BLANKLINE>
        """
        text = ""
        info = table.dialect_options[DIALECT_NAME]
        cluster = info.get("clusterby")
        if cluster:
            text += " CLUSTER BY ({})".format(
                ", ".join(
                    (
                        (self.denormalize_column_name(key) or key)
                        if isinstance(key, str)
                        else str(key)
                    )
                    for key in cluster
                )
            )
        return text

    def post_create_table(self, table: Table) -> str:
        text = self.handle_cluster_by(table)
        options = []
        invalid_options: list[str] = []

        for key, option in table.dialect_options[DIALECT_NAME].items():
            if isinstance(option, TableOption):
                options.append(option)
            elif key not in ["clusterby", "*"]:
                invalid_options.append(key)

        if len(invalid_options) > 0:
            raise UnexpectedOptionTypeError(sorted(invalid_options))

        if isinstance(table, CustomTableBase):
            options.sort(key=lambda x: (x.priority.value, x.option_name), reverse=True)
            for option in options:
                text += "\t" + option.render_option(self)
        elif len(options) > 0:
            raise CustomOptionsAreOnlySupportedOnSnowflakeTables()

        return text

    def _append_rely(self, constraint: Any, text: str) -> str:
        """Append the Snowflake ``RELY`` constraint property when opted in.

        Snowflake does not enforce PRIMARY KEY / UNIQUE / FOREIGN KEY
        constraints; ``RELY`` tells the optimizer it may trust them for query
        rewrites such as join elimination. It is opt-in per constraint via the
        ``snowflake_rely=True`` dialect keyword (SNOW-1023317) and defaults off
        so existing DDL is unchanged.
        """
        if text and constraint.dialect_options[DIALECT_NAME].get("rely"):
            text += " RELY"
        return text

    def visit_primary_key_constraint(
        self, constraint: PrimaryKeyConstraint, **kw: Any
    ) -> str:
        text = super().visit_primary_key_constraint(constraint, **kw)
        return self._append_rely(constraint, text)

    def visit_foreign_key_constraint(
        self, constraint: ForeignKeyConstraint, **kw: Any
    ) -> str:
        text = super().visit_foreign_key_constraint(constraint, **kw)
        return self._append_rely(constraint, text)

    def visit_unique_constraint(self, constraint: UniqueConstraint, **kw: Any) -> str:
        text = super().visit_unique_constraint(constraint, **kw)
        return self._append_rely(constraint, text)

    def _format_stage_prefix(self, stage) -> str:
        """Identifier-quote a stage's ``<namespace>.<name>`` prefix.

        ``ExternalStage.prepare_namespace`` stores the namespace with a trailing
        dot (or ``""``), so ``f"{stage.namespace}{stage.name}"`` always yields a
        clean dotted identifier (``"DB.SCH.S"`` or ``"S"``).
        ``quote_identifier_if_unsafe`` splits on dots internally, so the combined
        string can be passed directly — no manual strip/rejoin needed.
        Legal identifiers stay bare (no BCR).  (SNOW-3649858)
        """
        return self.preparer.quote_identifier_if_unsafe(
            f"{stage.namespace}{stage.name}"
        )

    def visit_create_stage(self, create_stage: CreateStage, **kw: Any) -> str:
        """
        This visitor will create the SQL representation for a CREATE STAGE command.
        """
        # Render the storage URL/credentials/encryption through the shared,
        # escaped helpers rather than repr(container): repr() is a debug
        # representation (and is redacted separately to hide secrets),
        # and using it as a SQL serialiser left single-quote escaping incomplete
        # (SNOW-3649858).
        container = create_stage.container
        deterministic = kw.get("deterministic", False)
        strict = getattr(self.dialect, "strict_host_names", False)
        uri = _render_storage_uri(container, strict=strict)
        # credentials_used / encryption_used exist on CloudStorageLocation
        # subclasses (buckets) but not on ExternalStage; read defensively so the
        # union type checks and an ExternalStage container renders no creds.
        credentials_used = getattr(container, "credentials_used", None)
        credentials = (
            _render_storage_credentials(credentials_used, deterministic)
            if credentials_used
            else ""
        )
        encryption_used = getattr(container, "encryption_used", None)
        encryption = (
            _render_storage_encryption(encryption_used, deterministic)
            if encryption_used
            else ""
        )
        storage = "URL={}{}{}".format(
            uri,
            f" {credentials}" if credentials else "",
            f" {encryption}" if encryption else "",
        )
        return "CREATE {or_replace}{temporary}STAGE {prefix} {storage}".format(
            or_replace="OR REPLACE " if create_stage.replace_if_exists else "",
            temporary="TEMPORARY " if create_stage.temporary else "",
            prefix=self._format_stage_prefix(create_stage.stage),
            storage=storage,
        )

    def visit_create_file_format(self, file_format: CreateFileFormat, **kw: Any) -> str:
        """
        This visitor will create the SQL representation for a CREATE FILE FORMAT
        command.
        """
        options = " ".join(
            [
                f"{name} = {file_format.formatter.value_repr(name, value)}"
                for name, value in file_format.formatter.options.items()
            ]
        )
        text = "CREATE {}FILE FORMAT {}{} TYPE='{}' {}".format(
            "OR REPLACE " if file_format.replace_if_exists else "",
            "IF NOT EXISTS " if file_format.if_not_exists else "",
            # format_name is a (possibly schema-qualified) identifier; quote any
            # unsafe part to prevent unintended DDL (SNOW-3649881).
            self.preparer.quote_identifier_if_unsafe(file_format.format_name),
            file_format.formatter.file_format,
            options,
        )
        if file_format.comment is not None:
            text += " COMMENT = '{}'".format(
                escape_string_literal_interior(file_format.comment)
            )
        return text

    def visit_drop_index(self, drop: DropIndex, **kw: Any) -> str:
        """Render ``DROP INDEX [IF EXISTS] <table>.<index>``.

        Snowflake hybrid-table indexes are table-qualified
        (https://docs.snowflake.com/en/sql-reference/sql/drop-index). SQLAlchemy's
        default compiler emits PostgreSQL-style ``<schema>.<index>``, which
        Snowflake then treats as a table name.
        """
        index = drop.element
        if index.table is None:
            raise sa_exc.CompileError(
                "Snowflake DROP INDEX requires the index's table "
                "(DROP INDEX <table>.<index>)"
            )
        if_exists = "IF EXISTS " if drop.if_exists else ""
        table_name = self.preparer.format_table(index.table)
        index_name = self._prepared_index_name(index, include_schema=False)
        return f"DROP INDEX {if_exists}{table_name}.{index_name}"

    def visit_drop_table_comment(self, drop: DropTableComment, **kw: Any) -> str:
        """Snowflake does not support setting table comments as NULL.

        Reflection has to account for this and convert any empty comments to NULL.
        """
        table_name = self.preparer.format_table(drop.element)
        return f"COMMENT ON TABLE {table_name} IS ''"

    def visit_drop_column_comment(self, drop: DropColumnComment, **kw: Any) -> str:
        """Snowflake does not support directly setting column comments as NULL.

        Instead we are forced to use the ALTER COLUMN ... UNSET COMMENT instead.
        """
        return "ALTER TABLE {} ALTER COLUMN {} UNSET COMMENT".format(
            self.preparer.format_table(drop.element.table),
            self.preparer.format_column(drop.element),
        )

    def visit_identity_column(self, identity: Identity, **kw: Any) -> str:
        text = "IDENTITY"
        if identity.start is not None or identity.increment is not None:
            start = 1 if identity.start is None else identity.start
            increment = 1 if identity.increment is None else identity.increment
            text += f"({start},{increment})"
        if identity.order is not None:
            order = "ORDER" if identity.order else "NOORDER"
            text += f" {order}"
        return text

    def get_identity_options(self, identity_options: IdentityOptions) -> str:
        text = []
        if identity_options.increment is not None:
            text.append("INCREMENT BY %d" % identity_options.increment)
        if identity_options.start is not None:
            text.append("START WITH %d" % identity_options.start)
        if identity_options.minvalue is not None:
            text.append("MINVALUE %d" % identity_options.minvalue)
        if identity_options.maxvalue is not None:
            text.append("MAXVALUE %d" % identity_options.maxvalue)
        if identity_options.nominvalue is not None:
            text.append("NO MINVALUE")
        if identity_options.nomaxvalue is not None:
            text.append("NO MAXVALUE")
        if identity_options.cache is not None:
            text.append("CACHE %d" % identity_options.cache)
        if identity_options.cycle is not None:
            text.append("CYCLE" if identity_options.cycle else "NO CYCLE")
        if identity_options.order is not None:
            text.append("ORDER" if identity_options.order else "NOORDER")
        return " ".join(text)


class SnowflakeTypeCompiler(compiler.GenericTypeCompiler):
    def _render_string_type(
        self,
        name: str,
        length: int | None,
        collation: str | None,
        collation_schema: str | None = None,
        identifier_preparer: Any = None,
        **kw: Any,
    ) -> str:
        """Render a string type, emitting collation as a Snowflake literal.

        Snowflake renders column collation as a single-quoted string literal
        (e.g. ``VARCHAR(100) COLLATE 'en-ci'``); SQLAlchemy's default emits a
        double-quoted identifier, which is invalid Snowflake syntax.

        ``collation_schema`` / ``identifier_preparer`` are accepted for
        SQLAlchemy 2.1 compatibility (2.1 passes them positionally from
        ``visit_VARCHAR``/``visit_CHAR``).  Snowflake has no schema-qualified
        collations, so ``collation_schema`` is ignored.
        """
        text = name
        if length:
            text += f"({length})"
        if collation:
            escaped = collation.replace("'", "''")
            text += f" COLLATE '{escaped}'"
        return text

    def visit_BYTEINT(self, type_: sqltypes.SmallInteger, **kw: Any) -> str:
        return "BYTEINT"

    def visit_CHARACTER(self, type_: sqltypes.String, **kw: Any) -> str:
        return "CHARACTER"

    def visit_DEC(self, type_: sqltypes.Numeric, **kw: Any) -> str:
        return "DEC"

    def visit_DOUBLE(self, type_: sqltypes.Float, **kw: Any) -> str:
        return "DOUBLE"

    def visit_FIXED(self, type_: sqltypes.Numeric, **kw: Any) -> str:
        return "FIXED"

    def visit_INT(self, type_: sqltypes.Integer, **kw: Any) -> str:
        return "INT"

    def visit_NUMBER(self, type_: sqltypes.Numeric, **kw: Any) -> str:
        return "NUMBER"

    def visit_STRING(self, type_: sqltypes.String, **kw: Any) -> str:
        return "STRING"

    def visit_TINYINT(self, type_: sqltypes.Integer, **kw: Any) -> str:
        return "TINYINT"

    def visit_VARIANT(self, type_: VARIANT, **kw: Any) -> str:
        return "VARIANT"

    def _compile_inner_type(self, type_: sqltypes.TypeEngine) -> str:
        """Compile a structured type's inner type against *this* dialect.

        ``TypeEngine.compile()`` with no argument falls back to the type's
        ``_default_dialect()``.  For SQLAlchemy's own types that is a generic
        dialect, which renders Snowflake-relevant types incorrectly — notably
        ``Uuid`` becomes ``CHAR(32)`` because the generic dialect reports
        ``supports_native_uuid = False``, so ``ARRAY(Uuid())`` would silently
        produce ``ARRAY(CHAR(32))`` regardless of the Snowflake dialect's own
        setting.  Passing the real dialect keeps inner types consistent with
        how they render as standalone columns.
        """
        return type_.compile(dialect=self.dialect)

    def visit_MAP(self, type_: MAP, **kw: Any) -> str:
        not_null = f" {NOT_NULL}" if type_.not_null else ""
        key = self._compile_inner_type(type_.key_type)
        value = self._compile_inner_type(type_.value_type)
        return f"MAP({key}, {value}{not_null})"

    def visit_ARRAY(self, type_: ARRAY, **kw: Any) -> str:
        return "ARRAY"

    def visit_SNOWFLAKE_ARRAY(self, type_: ARRAY, **kw: Any) -> str:
        if type_.is_semi_structured:
            return "ARRAY"
        not_null = f" {NOT_NULL}" if type_.not_null else ""
        value = self._compile_inner_type(type_.value_type)  # type: ignore[arg-type]
        return f"ARRAY({value}{not_null})"

    def visit_OBJECT(self, type_: OBJECT, **kw: Any) -> str:
        if type_.is_semi_structured:
            return "OBJECT"
        else:
            contents = []
            ip = self.dialect.identifier_preparer
            for key in type_.items_types:
                if len(key) >= 2 and key[0] == '"' and key[-1] == '"':
                    inner = key[1:-1].replace('""', '"')
                else:
                    inner = key
                quoted_key = ip.quote(inner)
                field_type = self._compile_inner_type(type_.items_types[key][0])
                row_text = f"{quoted_key} {field_type}"
                # Type and not null is specified
                if len(type_.items_types[key]) > 1:
                    row_text += f"{' NOT NULL' if type_.items_types[key][1] else ''}"
                contents.append(row_text)
            return "OBJECT" if contents == [] else f"OBJECT({', '.join(contents)})"

    def visit_BLOB(self, type_: sqltypes.LargeBinary, **kw: Any) -> str:
        return "BINARY"

    def visit_datetime(self, type_: sqltypes.DateTime, **kw: Any) -> str:
        if type_.timezone:
            return "TIMESTAMP_TZ"
        return "datetime"

    def visit_DATETIME(self, type_: sqltypes.DateTime, **kw: Any) -> str:
        if type_.timezone:
            return "TIMESTAMP_TZ"
        return "DATETIME"

    def visit_TIMESTAMP_NTZ(self, type_: TIMESTAMP_NTZ, **kw: Any) -> str:
        return "TIMESTAMP_NTZ"

    def visit_TIMESTAMP_TZ(self, type_: TIMESTAMP_TZ, **kw: Any) -> str:
        return "TIMESTAMP_TZ"

    def visit_TIMESTAMP_LTZ(self, type_: TIMESTAMP_LTZ, **kw: Any) -> str:
        return "TIMESTAMP_LTZ"

    def visit_TIMESTAMP(self, type_: sqltypes.TIMESTAMP, **kw: Any) -> str:
        if type_.timezone:
            return "TIMESTAMP_TZ"
        return "TIMESTAMP"

    def visit_GEOGRAPHY(self, type_: GEOGRAPHY, **kw: Any) -> str:
        return "GEOGRAPHY"

    def visit_GEOMETRY(self, type_: GEOMETRY, **kw: Any) -> str:
        return "GEOMETRY"

    def visit_DECFLOAT(self, type_: DECFLOAT, **kw: Any) -> str:
        return "DECFLOAT"

    def visit_VECTOR(self, type_: VECTOR, **kw: Any) -> str:
        return f"VECTOR({type_.element_type}, {type_.dimension})"


construct_arguments = [(Table, {"clusterby": None})]

functions.register_function("flatten", flatten, "snowflake")
