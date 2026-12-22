#
# Copyright (c) 2012-2023 Snowflake Computing Inc. All rights reserved.
#
# Tests for connection arguments and URL handling.
#
# These tests document the expected behaviour of the strict URL/connection
# parameter handling: validated URL authority fields, percent-encoded user, and
# sensitive connector kwargs that must travel via connect_args= rather than the
# URL query string.
#

import re
from typing import Any

import pytest
import sqlalchemy
from sqlalchemy import exc
from sqlalchemy.engine.url import URL as SAUrl
from sqlalchemy.engine.url import make_url

from snowflake.sqlalchemy import URL, base
from snowflake.sqlalchemy.snowdialect import (
    _URL_QUERY_BLOCKED_KWARGS,
    _cast_query_params,
    _normalized_account_host,
    _split_database_namespace,
    _url_path_identifiers,
    _url_path_identifiers_sa20,
    _url_path_identifiers_sa21,
)
from snowflake.sqlalchemy.util import connector_param_types

SQLALCHEMY_VERSION = tuple(map(int, sqlalchemy.__version__.split(".")[:2]))

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _dialect():
    return base.dialect()


def _url_query(raw_url: str) -> dict:
    """Return the query-param dict for a raw URL string."""
    return dict(make_url(raw_url).query)


def _url_netloc(raw_url: str) -> str:
    """Return the netloc (authority) part of a raw URL string."""
    from urllib.parse import urlsplit

    return urlsplit(raw_url).netloc


# Every connector kwarg that is not settable via the URL query string, paired
# with a representative value.  Shared by the rejection tests (secure mode →
# must raise) and the legacy-mode regression tests (flag set → must warn and
# forward).  Mirrors snowdialect._URL_QUERY_BLOCKED_KWARGS.
_ALL_BLOCKED_PARAMS = [
    ("host", "other.example.com"),
    ("protocol", "http"),
    ("token_file_path", "/etc/passwd"),
    ("private_key_file", "/root/.ssh/id_rsa"),
    ("ocsp_response_cache_filename", "/tmp/ocsp.cache"),
    ("connection_diag_log_path", "/tmp/diag.log"),
    ("crl_cache_dir", "/tmp/crl"),
    ("unsafe_file_write", "true"),
    ("unsafe_skip_file_permissions_check", "true"),
    ("unsafe_skip_config_file_permissions_check", "true"),
    ("crl_unsafe_skip_file_permissions_check", "true"),
]

# Blocked kwargs that were introduced in connector 4.x and are legitimately
# absent from the connector's parameter table when running against connector 3.x.
# The dialect still blocks them on 3.x (harmless) so they stay in
# _URL_QUERY_BLOCKED_KWARGS; this set lets the integrity test below skip the
# presence check for version-specific entries.
_BLOCKED_KWARGS_4X_ONLY: frozenset = frozenset({"crl_cache_dir"})

# Blocked kwargs removed or renamed by connector 5.x, hence absent from its
# parameter table.  ``ocsp_response_cache_filename`` has no 5.x counterpart
# (OCSP handling moved into the native core); ``unsafe_skip_file_permissions_check``
# was split into the two 5.x names below.  Both stay blocked so the denylist
# remains effective on 4.x.
_BLOCKED_KWARGS_ABSENT_IN_5X: frozenset = frozenset(
    {"ocsp_response_cache_filename", "unsafe_skip_file_permissions_check"}
)

# The 5.x replacements for the split kwarg above; absent on 4.x.
_BLOCKED_KWARGS_5X_ONLY: frozenset = frozenset(
    {
        "unsafe_skip_config_file_permissions_check",
        "crl_unsafe_skip_file_permissions_check",
    }
)


class TestURLFieldEncoding:
    """URL() must reject or encode account/user/region values that contain
    URL metacharacters so that no unintended query parameters are introduced.

    Example handled here:
        URL(account='x?host=other.example.com&account=x&protocol=http&z=',
            user='svc_user', password='SuperSecret!', database='DB', warehouse='WH')
    must not produce a DSN whose query string carries extra params that
    create_connect_args would then forward to the connector.
    """

    @pytest.fixture(autouse=True)
    def _unset_legacy_flag(self, monkeypatch):
        """Run every test in this class with the strict code path.

        The removed shim honoured SNOWFLAKE_SQLALCHEMY_LEGACY_URL_PARAMS; clear it
        so a stray value in the environment cannot influence these tests.
        """
        monkeypatch.delenv("SNOWFLAKE_SQLALCHEMY_LEGACY_URL_PARAMS", raising=False)

    # --- account fields -----------------------------------------------------

    def test_account_with_question_mark_raises_or_is_encoded(self):
        """account containing '?' must not introduce query parameters."""
        metachar_value = "x?host=other.example.com&account=x&protocol=http&z="
        try:
            result = URL(
                account=metachar_value,
                user="svc_user",
                password="SuperSecret!",
                database="DB",
                warehouse="WH",
            )
        except exc.ArgumentError:
            return  # Raising is the preferred behaviour

        # If it didn't raise, no extra params may appear in the query string
        parsed = make_url(result)
        q = dict(parsed.query)
        assert "host" not in q, (
            "account value introduced 'host' query param: "
            f"URL was {result!r}, query={q}"
        )
        assert "protocol" not in q, (
            "account value introduced 'protocol' query param: "
            f"URL was {result!r}, query={q}"
        )

    def test_account_with_at_sign_raises_or_is_safe(self):
        """account containing '@' would change the userinfo/host split."""
        try:
            result = URL(
                account="x@other.com",
                user="svc",
                password="pw",
            )
        except exc.ArgumentError:
            return

        # Must not produce a netloc whose host part includes other.com
        netloc = _url_netloc(result)
        assert "other.com" not in netloc.split("@")[-1], (
            f"@ in account changed the host to include other.com; netloc={netloc!r}"
        )

    def test_account_with_slash_raises_or_is_safe(self):
        """account containing '/' would change the path component."""
        try:
            result = URL(account="x/y", user="u", password="pw")
        except exc.ArgumentError:
            return

        parsed = make_url(result)
        # The path must refer only to the database and schema, not extra segments
        assert parsed.host not in (
            "",
            None,
        ), f"slash in account broke host parsing; got URL {result!r}"

    def test_account_with_ampersand_raises_or_is_safe(self):
        """account containing '&' must not introduce extra query params."""
        try:
            result = URL(account="acct&warehouse=OTHER", user="u", password="pw")
        except exc.ArgumentError:
            return

        q = _url_query(result)
        assert "warehouse" not in q or q.get("warehouse") != "OTHER", (
            f"& in account introduced warehouse query param; query={q}"
        )

    # --- user field ---------------------------------------------------------

    def test_user_with_at_sign_is_encoded(self):
        """user containing '@' must be percent-encoded so the host is preserved."""
        result = URL(account="myaccount", user="alice@example.com", password="pw")

        # The host derived from account must still be myaccount (+ .snowflakecomputing.com)
        netloc = _url_netloc(result)
        host_part = netloc.split("@")[-1]
        assert "example.com" not in host_part, (
            f"@ in user changed the host; netloc={netloc!r}"
        )

    def test_user_with_question_mark_is_encoded(self):
        """user containing '?' must be encoded, not treated as start of query string."""
        result = URL(account="acct", user="user?host=other.com", password="pw")

        # The extra parameter must not appear as a real query param
        q = _url_query(result)
        assert "host" not in q, (
            f"'?' in user introduced 'host' query param; URL was {result!r}, query={q}"
        )

    def test_user_with_hash_is_encoded(self):
        """user containing '#' must be encoded so it doesn't start a fragment."""
        result = URL(account="acct", user="user#fragment", password="pw")

        from urllib.parse import urlsplit

        parsed_raw = urlsplit(result)
        assert parsed_raw.fragment == "", (
            f"'#' in user leaked into URL fragment; URL was {result!r}"
        )

    # --- region field -------------------------------------------------------

    def test_region_with_question_mark_raises_or_is_safe(self):
        """region containing '?' must not introduce query parameters."""
        try:
            result = URL(
                account="acct",
                user="u",
                password="pw",
                region="us-east-1?host=other.com",
            )
        except exc.ArgumentError:
            return

        q = _url_query(result)
        assert "host" not in q, (
            f"'?' in region introduced 'host' query param; query={q}"
        )

    # --- valid inputs still work --------------------------------------------

    def test_normal_account_is_unchanged(self):
        """A plain account locator (alphanum + hyphens + dots) must pass through."""
        result = URL(account="xy12345.us-east-1", user="admin", password="pw")
        assert "xy12345.us-east-1" in result

    def test_normal_user_with_no_special_chars_is_unchanged(self):
        """A plain username must be unaffected by any encoding."""
        result = URL(account="acct", user="svc_user_01", password="pw")
        assert "svc_user_01" in result

    def test_normal_region_is_unchanged(self):
        """A plain region string (e.g. eu-central-1) must pass through."""
        result = URL(account="acct", user="u", password="pw", region="eu-central-1")
        assert "eu-central-1" in result

    def test_combined_metachars_account_is_rejected(self):
        """End-to-end check: an account combining several URL metacharacters is
        rejected at build time.

        With the strict code path (legacy flag unset, enforced by the autouse
        fixture above) URL() rejects the account outright, so the extra
        host/protocol values never reach create_connect_args or the connector.
        """
        with pytest.raises(exc.ArgumentError, match="(?i)account"):
            URL(
                account="x?host=other.example.com&account=x&protocol=http&z=",
                user="svc_user",
                password="SuperSecret!",
                database="DB",
                warehouse="WH",
            )


class TestSensitiveParamsRequireConnectArgs:
    """Sensitive connector kwargs must be supplied via connect_args=,
    not the URL query string.

    create_connect_args does not accept query parameters that change the
    connection target or transport, read or write local files, or relax a
    connector safety check — directing callers to the connect_args= path, which
    is under the application's control.
    """

    @pytest.fixture(autouse=True)
    def _unset_legacy_flag(self, monkeypatch):
        """Run every test in this class with the strict code path.

        The removed shim honoured SNOWFLAKE_SQLALCHEMY_LEGACY_URL_PARAMS; clear it
        so a stray value in the environment cannot influence these tests.
        """
        monkeypatch.delenv("SNOWFLAKE_SQLALCHEMY_LEGACY_URL_PARAMS", raising=False)

    # --- sensitive params are rejected from the URL query -------------------

    @pytest.mark.parametrize("param,value", _ALL_BLOCKED_PARAMS)
    def test_sensitive_query_param_is_rejected(self, param, value):
        """Each sensitive kwarg must raise ArgumentError when set via the URL query
        string in the strict (non-legacy) mode.

        Covers connection target (host), transport (protocol), local file reads
        (token_file_path, private_key_file), local file writes
        (ocsp_response_cache_filename, connection_diag_log_path, crl_cache_dir),
        and connector safety flags (unsafe_file_write,
        unsafe_skip_file_permissions_check).
        """
        dialect = _dialect()
        url = SAUrl.create(
            "snowflake",
            username="u",
            password="p",
            host="legit-account",
            query={param: value},
        )
        with pytest.raises(exc.ArgumentError, match="(?i)" + re.escape(param)):
            dialect.create_connect_args(url)

    # --- combined params -----------------------------------------------------

    def test_combined_sensitive_params_are_rejected(self):
        """A URL combining several sensitive params (host + oauth +
        token_file_path) must still be rejected."""
        dialect = _dialect()
        url = SAUrl.create(
            "snowflake",
            username="u",
            password="p",
            host="legit-account",
            query={
                "host": "other.example.com",
                "authenticator": "oauth",
                "token_file_path": "/var/run/secrets/kubernetes.io/serviceaccount/token",
            },
        )
        with pytest.raises(exc.ArgumentError):
            dialect.create_connect_args(url)

    # --- legitimate params still work ---------------------------------------

    def test_safe_query_params_warehouse_and_role_are_forwarded(self):
        """Ordinary params (warehouse, role) must still work."""
        dialect = _dialect()
        url = SAUrl.create(
            "snowflake",
            username="u",
            password="p",
            host="my-account",
            query={"warehouse": "COMPUTE_WH", "role": "ANALYST"},
        )
        _, opts = dialect.create_connect_args(url)
        assert opts.get("warehouse") == "COMPUTE_WH"
        assert opts.get("role") == "ANALYST"

    def test_safe_query_param_account_is_forwarded(self):
        """account in query (used with explicit host= in URL) must still work."""
        dialect = _dialect()
        url = SAUrl.create(
            "snowflake",
            username="u",
            password="p",
            host="my-account.snowflakecomputing.com",
            query={"account": "my-account"},
        )
        _, opts = dialect.create_connect_args(url)
        assert opts.get("account") == "my-account"

    def test_safe_query_param_authenticator_externalbrowser_is_forwarded(self):
        """authenticator=externalbrowser must still reach the connector."""
        dialect = _dialect()
        url = SAUrl.create(
            "snowflake",
            username="u",
            password="",
            host="my-account",
            query={"authenticator": "externalbrowser"},
        )
        _, opts = dialect.create_connect_args(url)
        assert opts.get("authenticator") == "externalbrowser"

    def test_safe_query_param_schema_is_forwarded(self):
        """schema in query must still be accepted."""
        dialect = _dialect()
        url = SAUrl.create(
            "snowflake",
            username="u",
            password="p",
            host="my-account",
            query={"schema": "MY_SCHEMA"},
        )
        _, opts = dialect.create_connect_args(url)
        assert opts.get("schema") == "MY_SCHEMA"


class TestBlockedKwargsIntegrity:
    """Guard the block-list and document why an allowlist can't replace it.

    Every restricted name is a *valid* connector kwarg (present in the connector's
    parameter table).  That is exactly why an allowlist built from that table
    would not help — it would admit all of these
    parameters.  The denylist must therefore be explicit, and these tests keep it
    anchored to real connector kwargs so it cannot silently drift.
    """

    def test_every_blocked_kwarg_is_a_real_connector_kwarg(self):
        """Each blocked name must exist in the connector's parameter table.

        Doubles as drift protection: if a future connector release renames or
        removes one of these kwargs, this test fails and prompts a review of the
        block-list rather than letting it quietly point at a non-existent name.

        The table is read via ``connector_param_types()`` so it resolves on both
        4.x (``DEFAULT_CONFIGURATION``) and 5.x (generated ``ConnectionConfig``).

        Kwargs listed in ``_BLOCKED_KWARGS_4X_ONLY`` were added in connector 4.x
        and are legitimately absent when running against 3.x; those in
        ``_BLOCKED_KWARGS_ABSENT_IN_5X`` were removed/renamed by 5.x, those in
        ``_BLOCKED_KWARGS_5X_ONLY`` only exist on 5.x.  All three are excluded
        from the hard assertion so the suite passes on 3.x, 4.x and 5.x while
        still catching *unexpected* drift.
        """
        connector_keys = set(connector_param_types())
        missing = sorted(_URL_QUERY_BLOCKED_KWARGS - connector_keys)
        # Exclude names that are legitimately version-specific.
        unexpected_missing = sorted(
            set(missing)
            - _BLOCKED_KWARGS_4X_ONLY
            - _BLOCKED_KWARGS_ABSENT_IN_5X
            - _BLOCKED_KWARGS_5X_ONLY
        )
        assert not unexpected_missing, (
            "blocked kwargs missing from the connector parameter table "
            f"(renamed/removed upstream?): {unexpected_missing}. "
            "This also confirms an allowlist of the parameter table would still "
            "admit the remaining blocked params."
        )

    def test_blocklist_is_a_nonempty_frozenset(self):
        """Sanity: the guard set is immutable and not accidentally emptied."""
        assert isinstance(_URL_QUERY_BLOCKED_KWARGS, frozenset)
        assert _URL_QUERY_BLOCKED_KWARGS

    @pytest.mark.parametrize(
        "safe_param",
        ["account", "warehouse", "role", "database", "schema", "authenticator"],
    )
    def test_common_safe_params_are_not_over_blocked(self, safe_param):
        """Routine connection params must never be swept into the block-list."""
        assert safe_param not in _URL_QUERY_BLOCKED_KWARGS


class TestConnectArgsMigration:
    """Verify that the new recommended pattern works end-to-end.

    Blocked parameters must never be placed in the URL query string; they
    belong in connect_args= passed to create_engine().  These tests confirm
    that the safe path is fully functional.
    """

    @pytest.fixture(autouse=True)
    def _unset_legacy_flag(self, monkeypatch):
        """Run every test in this class with the strict code path.

        The removed shim honoured SNOWFLAKE_SQLALCHEMY_LEGACY_URL_PARAMS; clear it
        so a stray value in the environment cannot influence these tests.
        """
        monkeypatch.delenv("SNOWFLAKE_SQLALCHEMY_LEGACY_URL_PARAMS", raising=False)

    def test_url_with_no_blocked_params_is_accepted(self):
        """A URL carrying only safe query params must be accepted without error."""
        d = _dialect()
        url = SAUrl.create(
            "snowflake",
            username="user",
            password="pass",
            host="myaccount",
            query={"warehouse": "COMPUTE_WH", "role": "ANALYST", "timezone": "UTC"},
        )
        _, opts = d.create_connect_args(url)
        assert opts["warehouse"] == "COMPUTE_WH"
        assert opts["role"] == "ANALYST"
        assert opts["timezone"] == "UTC"

    def test_clean_account_and_user_produce_valid_url(self):
        """URL() with plain account/user must produce a well-formed connection string."""
        result = URL(account="xy12345.us-east-1", user="svc_user", password="secret")
        parsed = make_url(result)
        assert parsed.host == "xy12345.us-east-1"
        assert parsed.username == "svc_user"

    def test_user_with_at_sign_roundtrips_via_percent_encoding(self):
        """user='alice@example.com' must be percent-encoded in the URL but the
        connector receives the original plain value after SQLAlchemy decodes it."""
        result = URL(account="myaccount", user="alice@example.com", password="pw")
        from urllib.parse import urlsplit

        netloc = urlsplit(result).netloc
        host_part = netloc.split("@")[-1]
        assert "example.com" not in host_part, (
            f"@ in user leaked into host; netloc={netloc!r}"
        )
        # The encoded form must be present so SQLAlchemy can decode it back
        assert "alice" in result

    def test_user_with_special_chars_does_not_corrupt_url(self):
        """user containing '?', '#', ':' must be encoded, not treated as URL syntax."""
        from urllib.parse import urlsplit

        result = URL(account="acct", user="u?x=1#frag:pw", password="pw")
        raw = urlsplit(result)
        assert raw.query == "" or "x=1" not in raw.query
        assert raw.fragment == ""

    def test_protocol_absent_from_url_query_when_passed_via_connect_args(self):
        """Passing protocol via connect_args= must not appear in the URL query string
        and must not trigger any error from create_connect_args."""
        d = _dialect()
        # Simulate create_engine("snowflake://…", connect_args={"protocol": "https"})
        # connect_args are applied by SQLAlchemy after create_connect_args; the dialect
        # never sees them, so the URL must simply contain no blocked params.
        url = SAUrl.create(
            "snowflake",
            username="user",
            password="pass",
            host="myaccount",
            query={"warehouse": "WH"},
        )
        _, opts = d.create_connect_args(url)
        assert "protocol" not in opts  # not in URL query string
        assert opts["warehouse"] == "WH"


class TestLegacyURLParamsRemoved:
    """The ``legacy_url_params`` compatibility shim was removed in the major
    release.

    Blocked connection params are now unconditionally rejected from the URL query
    string, passing ``legacy_url_params`` raises a clear error pointing to the
    migration path, and the ``SNOWFLAKE_SQLALCHEMY_LEGACY_URL_PARAMS`` environment
    variable no longer relaxes the handling.
    """

    @pytest.fixture(autouse=True)
    def _clean_env(self, monkeypatch):
        monkeypatch.delenv("SNOWFLAKE_SQLALCHEMY_LEGACY_URL_PARAMS", raising=False)

    def test_kwarg_true_raises_actionable_error(self):
        """Passing legacy_url_params=True must raise a clear ArgumentError."""
        with pytest.raises(exc.ArgumentError, match="(?i)legacy_url_params"):
            base.dialect(legacy_url_params=True)

    def test_kwarg_false_raises_actionable_error(self):
        """Even legacy_url_params=False is rejected; the flag no longer exists."""
        with pytest.raises(exc.ArgumentError, match="(?i)legacy_url_params"):
            base.dialect(legacy_url_params=False)

    @pytest.mark.parametrize("param,value", _ALL_BLOCKED_PARAMS)
    def test_blocked_param_always_rejected(self, param, value):
        """Blocked params raise regardless of environment; no legacy warning path."""
        d = _dialect()
        url = SAUrl.create(
            "snowflake",
            username="u",
            password="p",
            host="legit-account",
            query={param: value},
        )
        with pytest.raises(exc.ArgumentError, match="(?i)" + re.escape(param)):
            d.create_connect_args(url)

    @pytest.mark.parametrize("flag_value", ["1", "true", "True", "TRUE"])
    def test_env_variable_no_longer_relaxes_blocking(self, flag_value, monkeypatch):
        """The removed env variable must not re-enable the shim."""
        monkeypatch.setenv("SNOWFLAKE_SQLALCHEMY_LEGACY_URL_PARAMS", flag_value)
        d = _dialect()
        url = SAUrl.create(
            "snowflake",
            username="u",
            password="p",
            host="legit-account",
            query={"protocol": "https"},
        )
        with pytest.raises(exc.ArgumentError, match="(?i)protocol"):
            d.create_connect_args(url)

    def test_account_with_metachar_always_raises(self, monkeypatch):
        """URL() must reject metachar authority fields even with the old env set."""
        monkeypatch.setenv("SNOWFLAKE_SQLALCHEMY_LEGACY_URL_PARAMS", "1")
        with pytest.raises(exc.ArgumentError):
            URL(account="x?extra=1", user="u", password="pw")


# ---------------------------------------------------------------------------
# Extracted create_connect_args helpers (pure, no live DB)
# ---------------------------------------------------------------------------


def _connect_database(raw_url: str) -> tuple[str, str | None]:
    """Return ``(database, schema)`` as create_connect_args derives them.

    Goes through ``make_url`` so each SQLAlchemy version hands the dialect the
    path it really produces (encoded on 2.0, decoded on 2.1).
    """
    _, opts = _dialect().create_connect_args(make_url(raw_url))
    return opts["database"], opts.get("schema")


class TestSplitDatabaseNamespace:
    """Snowflake ``db/schema`` grammar on the URL database path."""

    def test_single_part_returns_none_schema(self):
        assert _split_database_namespace("mydb") == ("mydb", None)

    def test_two_parts_split_db_schema(self):
        assert _split_database_namespace("mydb/myschema") == ("mydb", "myschema")

    def test_more_than_two_parts_raises(self):
        with pytest.raises(exc.ArgumentError) as ei:
            _split_database_namespace("db/schema/extra")
        assert "Invalid name space is specified: db/schema/extra" in str(ei.value)

    def test_quoted_parts_may_contain_slashes(self):
        assert _split_database_namespace('"elknna/b/c"/"uqtxqd/e/f"') == (
            '"elknna/b/c"',
            '"uqtxqd/e/f"',
        )

    def test_quoted_database_only_keeps_inner_slashes(self):
        assert _split_database_namespace('"a/b/c"') == ('"a/b/c"', None)

    def test_decoded_literal_plus_is_not_turned_into_space(self):
        """A plus-decode (``unquote_plus``) would corrupt names containing ``+``."""
        assert _split_database_namespace('"a+b"/"c+d"') == ('"a+b"', '"c+d"')

    def test_doubled_quotes_do_not_end_the_identifier(self):
        assert _split_database_namespace('"a""/b"/"c"') == ('"a""/b"', '"c"')

    def test_mixed_quoted_and_unquoted_parts(self):
        assert _split_database_namespace('"a/b"/schema') == ('"a/b"', "schema")
        assert _split_database_namespace('db/"c/d"') == ("db", '"c/d"')


class TestUrlPathIdentifiers:
    """Per-SQLAlchemy-version decoding of the URL database slot."""

    def test_sa20_decodes_once(self):
        assert _url_path_identifiers_sa20("%22a%2Fb%22/my%20schema") == [
            '"a/b"',
            "my schema",
        ]

    def test_sa20_does_not_plus_decode(self):
        assert _url_path_identifiers_sa20("a+b") == ["a+b"]

    def test_sa20_raw_quoted_value_keeps_literal_percent(self):
        """A raw ``"`` means a raw (``URL.create``) value; its ``%`` is literal."""
        assert _url_path_identifiers_sa20('"a%20b"/sch') == ['"a%20b"', "sch"]

    def test_sa20_value_without_percent_is_unchanged(self):
        assert _url_path_identifiers_sa20('"a/b"/sch') == ['"a/b"', "sch"]

    def test_sa20_raw_quoted_database_does_not_block_encoded_schema(self):
        assert _url_path_identifiers_sa20('"db"/%22a%20b%22') == ['"db"', '"a b"']

    def test_sa20_raw_quoted_schema_does_not_block_encoded_database(self):
        assert _url_path_identifiers_sa20('%22a%20b%22/"schema"') == [
            '"a b"',
            '"schema"',
        ]

    def test_sa20_encoded_unquoted_slash_still_separates(self):
        assert _url_path_identifiers_sa20("a%2Fb") == ["a", "b"]

    def test_sa21_splits_without_decoding(self):
        assert _url_path_identifiers_sa21('"a%20b"/sch') == ['"a%20b"', "sch"]

    def test_active_decoder_matches_installed_sqlalchemy(self):
        expected = (
            _url_path_identifiers_sa21
            if SQLALCHEMY_VERSION >= (2, 1)
            else _url_path_identifiers_sa20
        )
        assert _url_path_identifiers is expected


class TestUrlDatabasePath:
    """End-to-end ``make_url`` -> create_connect_args, identical on SA 2.0 and 2.1."""

    def test_percent_encoded_parts_are_decoded(self):
        assert _connect_database("snowflake://u:p@acct/my%20db/my%20schema") == (
            "my db",
            "my schema",
        )

    def test_percent_encoded_inner_slashes_stay_in_quoted_names(self):
        assert _connect_database(
            "snowflake://u:p@acct/%22a%2Fb%2Fc%22/%22d%2Fe%2Ff%22"
        ) == ('"a/b/c"', '"d/e/f"')

    def test_unquoted_percent_encoded_slash_is_the_namespace_separator(self):
        """Unquoted Snowflake identifiers cannot contain ``/``.

        An encoded ``%2F`` outside quotes is therefore the db/schema delimiter.
        """
        assert _connect_database("snowflake://u:p@acct/a%2Fb") == ("a", "b")

    def test_quoted_percent_encoded_plus_decodes_to_literal_plus(self):
        assert _connect_database("snowflake://u:p@acct/%22a%2Bb%22/%22c%2Bd%22") == (
            '"a+b"',
            '"c+d"',
        )

    def test_raw_quoted_database_with_encoded_schema(self):
        """Each identifier is decoded on its own (raw ``"db"``, encoded schema)."""
        assert _connect_database('snowflake://u:p@acct/"db"/%22a%20b%22') == (
            '"db"',
            '"a b"',
        )

    def test_encoded_database_with_raw_quoted_schema(self):
        assert _connect_database('snowflake://u:p@acct/%22a%20b%22/"schema"') == (
            '"a b"',
            '"schema"',
        )

    def test_raw_quoted_database_with_encoded_quoted_slash_schema(self):
        assert _connect_database('snowflake://u:p@acct/"db"/%22a%2Fb%22') == (
            '"db"',
            '"a/b"',
        )

    def test_encoded_unquoted_slash_after_raw_part_is_too_many_parts(self):
        with pytest.raises(exc.ArgumentError):
            _connect_database('snowflake://u:p@acct/"x"/a%2Fb')

    def test_literal_percent_in_quoted_name_is_decoded_only_once(self):
        """``%2520`` is a literal ``%20`` inside the quoted name.

        SQLAlchemy 2.1 already decoded the path, so decoding again would turn
        ``"a%20b"`` into ``"a b"``.
        """
        assert _connect_database("snowflake://u:p@acct/%22a%2520b%22/sch") == (
            '"a%20b"',
            "sch",
        )


class TestNormalizedAccountHost:
    def test_bare_account_is_normalized(self):
        assert _normalized_account_host("myaccount", None) == (
            "myaccount",
            "myaccount.snowflakecomputing.com",
            "443",
        )

    def test_org_style_dashes_preserved(self):
        account, host, port = _normalized_account_host("gnamsrm-vi65876", None)
        assert account == "gnamsrm-vi65876"
        assert host == "gnamsrm-vi65876.snowflakecomputing.com"
        assert port == "443"

    def test_already_fqdn_is_noop(self):
        assert _normalized_account_host("acct.snowflakecomputing.com", None) is None

    def test_explicit_port_is_noop(self):
        assert _normalized_account_host("myaccount", "443") is None

    def test_empty_port_still_normalizes(self):
        # Matches the original `not opts.get("port")`: a falsy port normalizes.
        assert _normalized_account_host("myaccount", "") is not None


class TestCastQueryParams:
    def test_empty_query_is_empty_dict(self):
        assert _cast_query_params({}, lambda n, v: v) == {}

    def test_values_are_cast_via_callback(self):
        out = _cast_query_params(
            {"a": "1", "b": "x"}, lambda n, v: int(v) if n == "a" else v
        )
        assert out == {"a": 1, "b": "x"}

    def test_blocked_kwarg_raises_exact_message(self):
        blocked = next(iter(_URL_QUERY_BLOCKED_KWARGS))
        with pytest.raises(exc.ArgumentError) as ei:
            _cast_query_params({blocked: "v"}, lambda n, v: v)
        msg = str(ei.value)
        assert f"Connection parameter {blocked!r} cannot be set via the URL" in msg
        assert "connect_args=" in msg


class TestAnyTypedQueryParams:
    """Connector params annotated ``Any`` have no type to cast to (GH #762)."""

    def test_any_is_never_reported_as_an_expected_type(self):
        """``Any`` is a class on Python 3.11+, but ``isinstance`` rejects it."""
        offending = {
            name: types
            for name, types in connector_param_types().items()
            if Any in types
        }
        assert offending == {}

    def test_private_key_url_param_is_passed_through_unchanged(self):
        """``ConnectionConfig.private_key`` is ``Any | None`` on connector 5.x."""
        url = SAUrl.create(
            "snowflake",
            username="user",
            host="myaccount",
            query={"private_key": "MIIEvQIBADANBg==", "login_timeout": "30"},
        )
        _, opts = _dialect().create_connect_args(url)
        assert opts["private_key"] == "MIIEvQIBADANBg=="
        assert opts["login_timeout"] == 30


class TestCreateConnectArgsNamespace:
    def test_single_part_database_is_not_re_unquoted(self):
        """A bare database keeps its exact value when there is nothing to decode.

        ``+`` must not be rewritten as a space (``unquote_plus``).
        """
        d = _dialect()
        url = SAUrl.create(
            "snowflake", username="u", password="p", host="acct", database="foo+bar"
        )
        _, opts = d.create_connect_args(url)
        assert opts["database"] == "foo+bar"
        assert "schema" not in opts

    def test_encoded_quoted_database_only_is_written_back_decoded(self):
        assert _connect_database("snowflake://u:p@acct/%22a%2Fb%2Fc%22") == (
            '"a/b/c"',
            None,
        )

    def test_url_create_bare_database_with_literal_percent_is_verbatim(self):
        """``URL.create`` values are raw; a literal ``%20`` must not be decoded."""
        url = SAUrl.create(
            "snowflake", username="u", password="p", host="acct", database='"a%20b"'
        )
        _, opts = _dialect().create_connect_args(url)
        assert opts["database"] == '"a%20b"'
        assert "schema" not in opts

    def test_url_create_database_and_schema_with_literal_percent_is_verbatim(self):
        url = SAUrl.create(
            "snowflake",
            username="u",
            password="p",
            host="acct",
            database='"a%20b"/"c%20d"',
        )
        _, opts = _dialect().create_connect_args(url)
        assert (opts["database"], opts["schema"]) == ('"a%20b"', '"c%20d"')

    def test_two_part_database_splits_into_db_and_schema(self):
        d = _dialect()
        url = SAUrl.create(
            "snowflake", username="u", password="p", host="acct", database="db/sch"
        )
        _, opts = d.create_connect_args(url)
        assert opts["database"] == "db"
        assert opts["schema"] == "sch"

    def test_quoted_slash_names_roundtrip_from_url_helper(self):
        """URL() percent-encodes ``/`` in each component.

        make_url then either leaves encodings (SA 2.0) or decodes them (SA 2.1).
        Both must yield the quoted identifiers the connector expects.
        """
        generated = URL(
            account="acct",
            user="u",
            password="p",
            database='"a/b/c"',
            schema='"d/e/f"',
        )
        _, opts = _dialect().create_connect_args(make_url(generated))
        assert opts["database"] == '"a/b/c"'
        assert opts["schema"] == '"d/e/f"'

    def test_quoted_space_and_plus_roundtrip_from_url_helper(self):
        generated = URL(
            account="acct",
            user="u",
            password="p",
            database='"my db"',
            schema='"a+b"',
        )
        _, opts = _dialect().create_connect_args(make_url(generated))
        assert opts["database"] == '"my db"'
        assert opts["schema"] == '"a+b"'

    @pytest.mark.parametrize(
        "database, schema",
        [
            ("MYDB", None),
            ("MYDB", "PUBLIC"),
            ('"my db"', None),
            ('"my db"', '"s s"'),
            ('"a/b"', None),
            ('"a/b"', '"c/d"'),
            ('"a+b"', None),
            ('"a+b"', '"c+d"'),
            ('"a%b"', None),
            ('"a%20b"', '"c%20d"'),
            ("db", '"x y"'),
        ],
    )
    def test_url_helper_roundtrips_unchanged(self, database, schema):
        """``create_engine(URL(...))`` hands the connector the original values."""
        params = dict(account="acct", user="u", password="p", database=database)
        if schema is not None:
            params["schema"] = schema
        _, opts = _dialect().create_connect_args(make_url(URL(**params)))
        assert (opts["database"], opts.get("schema")) == (database, schema)
