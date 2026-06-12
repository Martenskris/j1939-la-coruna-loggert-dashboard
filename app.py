from __future__ import annotations

import hashlib
import os
import re
from pathlib import Path
from urllib.parse import urlparse
from typing import Iterable, Optional

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st
from azure.storage.blob import BlobServiceClient, ContainerClient

APP_DIR = Path(__file__).parent
CACHE_DIR = APP_DIR / ".cache" / "blobs"
SAMPLE_DIR = APP_DIR / "sample_data"

MAX_SIGNAL_OPTIONS = 5000
DEFAULT_ROW_LIMIT = 200_000

# Standaard KdG Azure Blob container voor dit dashboard.
# Je kunt extra opslagaccounts/containers configureren via Streamlit Secrets.
DEFAULT_AZURE_PROFILE_KEY = "kdg_css"
DEFAULT_AZURE_PROFILE_LABEL = "KdG CSS - La Coruna logger"
FIXED_AZURE_CONTAINER_URL = "https://storagekdgcss.blob.core.windows.net/cssinputcontainer1-parquet"
FIXED_AZURE_CONTAINER_NAME = "cssinputcontainer1-parquet"

TIMESTAMP_CANDIDATES = [
    "timestamp",
    "time",
    "datetime",
    "date_time",
    "event_time",
    "ts",
    "utc_time",
    "recorded_at",
]
SIGNAL_CANDIDATES = ["signal_name", "signal", "name", "measurement", "parameter", "spn_name"]
VALUE_CANDIDATES = ["value", "signal_value", "physical_value", "decoded_value", "val"]
UNIT_CANDIDATES = ["unit", "units", "uom"]
VEHICLE_CANDIDATES = ["vehicle_id", "vehicle", "vin", "device_id", "asset_id", "truck_id"]
TRIP_CANDIDATES = ["trip_id", "trip", "run_id", "session_id", "file_id"]
PGN_CANDIDATES = ["pgn", "PGN"]
SPN_CANDIDATES = ["spn", "SPN"]

NUMERIC_TYPES = {
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
    "FLOAT",
    "DOUBLE",
    "DECIMAL",
    "REAL",
}


def _safe_secret(section: str, key: str, default: str = "") -> str:
    try:
        value = st.secrets.get(section, {}).get(key, default)
        return str(value) if value is not None else default
    except Exception:
        return default


def _quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _quote_literal(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _sql_list(values: Iterable[str]) -> str:
    return "(" + ", ".join(_quote_literal(v) for v in values) + ")"


def _read_parquet_expr(paths: list[str]) -> str:
    quoted_paths = ", ".join(_quote_literal(str(Path(p))) for p in paths)
    return f"read_parquet([{quoted_paths}], union_by_name=true)"


def _normalize_type(dtype: str) -> str:
    dtype = dtype.upper()
    dtype = re.sub(r"\(.*\)", "", dtype)
    return dtype.strip()


def _first_existing(columns: list[str], candidates: list[str]) -> Optional[str]:
    lower = {c.lower(): c for c in columns}
    for candidate in candidates:
        if candidate.lower() in lower:
            return lower[candidate.lower()]
    return None


def _guess_timestamp(columns: list[str]) -> Optional[str]:
    exact = _first_existing(columns, TIMESTAMP_CANDIDATES)
    if exact:
        return exact
    for column in columns:
        lc = column.lower()
        if "timestamp" in lc or lc.endswith("_time") or lc in {"time", "ts"}:
            return column
    return columns[0] if columns else None


def _hash_blob_name(name: str) -> str:
    digest = hashlib.sha256(name.encode("utf-8")).hexdigest()[:16]
    suffix = Path(name).suffix or ".parquet"
    return digest + suffix


def _secrets_section(section: str):
    try:
        value = st.secrets.get(section, {})
        return value if hasattr(value, "items") else {}
    except Exception:
        return {}


def _get_mapping_value(mapping, key: str, default: str = "") -> str:
    try:
        value = mapping.get(key, default)
        return str(value) if value is not None else default
    except Exception:
        return default


def _container_name_from_url(container_url: str) -> str:
    try:
        parsed = urlparse(container_url)
        path = parsed.path.strip("/")
        return path.split("/", 1)[0] if path else ""
    except Exception:
        return ""


def get_storage_profiles() -> list[dict[str, str]]:
    """Return configured Azure storage/container profiles.

    Supported Streamlit Secrets formats:

    Backwards-compatible single profile:
    [azure]
    connection_string = "..."
    container_url = "https://account.blob.core.windows.net/container"
    container = "container"
    prefix = ""

    Multiple profiles:
    [storage_accounts.kdg_css]
    label = "KdG CSS"
    connection_string = "..."
    container_url = "https://account.blob.core.windows.net/container"
    container = "container"
    prefix = ""
    """
    default_profile = {
        "key": DEFAULT_AZURE_PROFILE_KEY,
        "label": DEFAULT_AZURE_PROFILE_LABEL,
        "connection_string": os.environ.get("AZURE_STORAGE_CONNECTION_STRING", "")
        or _safe_secret("azure", "connection_string", ""),
        "container_url": os.environ.get("AZURE_STORAGE_CONTAINER_URL", "")
        or _safe_secret("azure", "container_url", "")
        or FIXED_AZURE_CONTAINER_URL,
        "container": os.environ.get("AZURE_STORAGE_CONTAINER", "")
        or _safe_secret("azure", "container", "")
        or FIXED_AZURE_CONTAINER_NAME,
        "prefix": os.environ.get("AZURE_STORAGE_PREFIX", "") or _safe_secret("azure", "prefix", ""),
    }
    profiles: list[dict[str, str]] = [default_profile]

    storage_accounts = _secrets_section("storage_accounts")
    for key, cfg in storage_accounts.items():
        if not hasattr(cfg, "items"):
            continue
        container_url = _get_mapping_value(cfg, "container_url", "")
        container = _get_mapping_value(cfg, "container", "") or _container_name_from_url(container_url)
        profiles.append(
            {
                "key": str(key),
                "label": _get_mapping_value(cfg, "label", str(key)),
                "connection_string": _get_mapping_value(cfg, "connection_string", ""),
                "container_url": container_url,
                "container": container,
                "prefix": _get_mapping_value(cfg, "prefix", ""),
            }
        )

    # Remove exact duplicates while preserving order.
    seen: set[tuple[str, str, str]] = set()
    unique_profiles: list[dict[str, str]] = []
    for profile in profiles:
        marker = (profile.get("label", ""), profile.get("container_url", ""), profile.get("container", ""))
        if marker not in seen:
            seen.add(marker)
            unique_profiles.append(profile)
    return unique_profiles


def make_container_client(connection_string: str, container: str, container_url: str) -> ContainerClient:
    """Create a ContainerClient from either a connection string or a container URL.

    The container URL may be public or may include a SAS token, for example:
    https://account.blob.core.windows.net/container?sp=rl&st=...&sig=...
    """
    # Gebruik een connection string wanneer die ingevuld is.
    # Dat is nodig wanneer de vaste container-URL niet publiek leesbaar is.
    if connection_string and container:
        service = BlobServiceClient.from_connection_string(connection_string)
        return service.get_container_client(container)
    if container_url:
        return ContainerClient.from_container_url(container_url)
    raise ValueError("Er is geen Azure container-URL of connection string beschikbaar.")


@st.cache_data(show_spinner=False, ttl=300)
def list_azure_parquet_blobs(connection_string: str, container: str, prefix: str, container_url: str) -> list[str]:
    container_client = make_container_client(connection_string, container, container_url)
    blobs = []
    for blob in container_client.list_blobs(name_starts_with=prefix or None):
        name = blob.name
        if name.lower().endswith(".parquet"):
            blobs.append(name)
    return sorted(blobs)


def normalize_blob_prefix(prefix: str) -> str:
    prefix = (prefix or "").strip().lstrip("/")
    if prefix and not prefix.endswith("/"):
        prefix += "/"
    return prefix


def join_blob_prefix(base_prefix: str, child_folder: str) -> str:
    base = normalize_blob_prefix(base_prefix)
    child = (child_folder or "").strip().strip("/")
    if not child:
        return base
    return f"{base}{child}/"


@st.cache_data(show_spinner=False, ttl=300)
def list_azure_top_level_folders(connection_string: str, container: str, prefix: str, container_url: str) -> list[str]:
    """Return first-level folder names below the selected prefix.

    Azure Blob Storage has a flat namespace, but names with slashes behave like folders.
    This function shows the first path segment below the base prefix as a device/application choice.
    """
    container_client = make_container_client(connection_string, container, container_url)
    base_prefix = normalize_blob_prefix(prefix)
    folders: set[str] = set()

    # Fast path: ask Azure to walk one virtual folder level.
    try:
        for item in container_client.walk_blobs(name_starts_with=base_prefix or None, delimiter="/"):
            name = getattr(item, "name", "")
            if not name or not name.startswith(base_prefix):
                continue
            relative = name[len(base_prefix):].strip("/")
            if not relative:
                continue
            if name.endswith("/"):
                folders.add(relative.split("/", 1)[0])
            elif "/" in relative:
                folders.add(relative.split("/", 1)[0])
    except Exception:
        # Fallback: derive folder names from blob paths.
        for blob in container_client.list_blobs(name_starts_with=base_prefix or None):
            name = blob.name
            if not name.startswith(base_prefix):
                continue
            relative = name[len(base_prefix):]
            if "/" in relative:
                folder = relative.split("/", 1)[0].strip()
                if folder:
                    folders.add(folder)

    return sorted(folders, key=str.lower)


@st.cache_data(show_spinner=False)
def download_blobs_to_cache(connection_string: str, container: str, container_url: str, blob_names: tuple[str, ...]) -> list[str]:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    container_client = make_container_client(connection_string, container, container_url)

    local_paths: list[str] = []
    for blob_name in blob_names:
        local_path = CACHE_DIR / _hash_blob_name(blob_name)
        meta_path = local_path.with_suffix(local_path.suffix + ".blobname")
        if not local_path.exists() or not meta_path.exists() or meta_path.read_text() != blob_name:
            downloader = container_client.download_blob(blob_name)
            with open(local_path, "wb") as f:
                f.write(downloader.readall())
            meta_path.write_text(blob_name)
        local_paths.append(str(local_path))
    return local_paths


@st.cache_data(show_spinner=False)
def list_local_parquet_files(local_path: str) -> list[str]:
    path = Path(local_path).expanduser()
    if path.is_file() and path.suffix.lower() == ".parquet":
        return [str(path)]
    if path.is_dir():
        return sorted(str(p) for p in path.rglob("*.parquet"))
    return []


@st.cache_data(show_spinner=False)
def get_schema(paths: tuple[str, ...]) -> pd.DataFrame:
    con = duckdb.connect(database=":memory:")
    query = f"DESCRIBE SELECT * FROM {_read_parquet_expr(list(paths))}"
    return con.execute(query).fetchdf()


@st.cache_data(show_spinner=False)
def get_min_max_timestamp(paths: tuple[str, ...], ts_col: str, ts_mode: str) -> tuple[Optional[pd.Timestamp], Optional[pd.Timestamp]]:
    con = duckdb.connect(database=":memory:")
    ts_expr = timestamp_expression(ts_col, ts_mode)
    query = f"SELECT MIN({ts_expr}) AS min_ts, MAX({ts_expr}) AS max_ts FROM {_read_parquet_expr(list(paths))} WHERE {ts_expr} IS NOT NULL"
    df = con.execute(query).fetchdf()
    if df.empty:
        return None, None
    return pd.to_datetime(df.loc[0, "min_ts"]), pd.to_datetime(df.loc[0, "max_ts"])


@st.cache_data(show_spinner=False)
def distinct_values(paths: tuple[str, ...], column: str, limit: int = 1000) -> list[str]:
    con = duckdb.connect(database=":memory:")
    col = _quote_identifier(column)
    query = f"SELECT DISTINCT CAST({col} AS VARCHAR) AS v FROM {_read_parquet_expr(list(paths))} WHERE {col} IS NOT NULL ORDER BY 1 LIMIT {int(limit)}"
    return con.execute(query).fetchdf()["v"].astype(str).tolist()


@st.cache_data(show_spinner=False)
def long_signal_options(paths: tuple[str, ...], signal_col: str, limit: int = MAX_SIGNAL_OPTIONS) -> list[str]:
    return distinct_values(paths, signal_col, limit)


def timestamp_expression(ts_col: str, mode: str) -> str:
    c = _quote_identifier(ts_col)
    if mode == "epoch_s":
        return f"CAST(to_timestamp(CAST({c} AS DOUBLE)) AS TIMESTAMP)"
    if mode == "epoch_ms":
        return f"CAST(to_timestamp(CAST({c} AS DOUBLE) / 1000.0) AS TIMESTAMP)"
    if mode == "epoch_us":
        return f"CAST(to_timestamp(CAST({c} AS DOUBLE) / 1000000.0) AS TIMESTAMP)"
    return f"TRY_CAST({c} AS TIMESTAMP)"


def where_clause(
    ts_expr: str,
    start_ts: Optional[pd.Timestamp],
    end_ts: Optional[pd.Timestamp],
    extra_filters: dict[str, list[str]],
) -> str:
    clauses = [f"{ts_expr} IS NOT NULL"]
    if start_ts is not None:
        clauses.append(f"{ts_expr} >= TIMESTAMP {_quote_literal(pd.Timestamp(start_ts).isoformat(sep=' '))}")
    if end_ts is not None:
        clauses.append(f"{ts_expr} <= TIMESTAMP {_quote_literal(pd.Timestamp(end_ts).isoformat(sep=' '))}")
    for col, values in extra_filters.items():
        if values:
            clauses.append(f"CAST({_quote_identifier(col)} AS VARCHAR) IN {_sql_list(values)}")
    return " WHERE " + " AND ".join(clauses) if clauses else ""


def build_filters_ui(paths: tuple[str, ...], vehicle_col: Optional[str], trip_col: Optional[str]) -> dict[str, list[str]]:
    filters: dict[str, list[str]] = {}
    with st.sidebar.expander("Optionele filters", expanded=True):
        if vehicle_col:
            values = distinct_values(paths, vehicle_col, 2000)
            selected = st.multiselect("Voertuig", values, default=[])
            if selected:
                filters[vehicle_col] = selected
        if trip_col:
            values = distinct_values(paths, trip_col, 2000)
            selected = st.multiselect("Rit / sessie", values, default=[])
            if selected:
                filters[trip_col] = selected
    return filters


def query_long_data(
    paths: tuple[str, ...],
    ts_col: str,
    ts_mode: str,
    signal_col: str,
    value_col: str,
    unit_col: Optional[str],
    pgn_col: Optional[str],
    spn_col: Optional[str],
    selected_signals: list[str],
    start_ts: Optional[pd.Timestamp],
    end_ts: Optional[pd.Timestamp],
    filters: dict[str, list[str]],
    aggregation: str,
    row_limit: int,
) -> pd.DataFrame:
    con = duckdb.connect(database=":memory:")
    table = _read_parquet_expr(list(paths))
    ts_expr = timestamp_expression(ts_col, ts_mode)
    extra_filters = dict(filters)
    if selected_signals:
        extra_filters[signal_col] = selected_signals
    where = where_clause(ts_expr, start_ts, end_ts, extra_filters)

    sig = _quote_identifier(signal_col)
    val = f"TRY_CAST({_quote_identifier(value_col)} AS DOUBLE)"
    optional_cols = []
    if unit_col:
        optional_cols.append(f"ANY_VALUE({_quote_identifier(unit_col)}) AS unit")
    if pgn_col:
        optional_cols.append(f"ANY_VALUE({_quote_identifier(pgn_col)}) AS pgn")
    if spn_col:
        optional_cols.append(f"ANY_VALUE({_quote_identifier(spn_col)}) AS spn")
    optional_select = ", " + ", ".join(optional_cols) if optional_cols else ""

    if aggregation == "raw":
        unit_select = f", CAST({_quote_identifier(unit_col)} AS VARCHAR) AS unit" if unit_col else ", NULL AS unit"
        pgn_select = f", CAST({_quote_identifier(pgn_col)} AS VARCHAR) AS pgn" if pgn_col else ", NULL AS pgn"
        spn_select = f", CAST({_quote_identifier(spn_col)} AS VARCHAR) AS spn" if spn_col else ", NULL AS spn"
        query = f"""
            SELECT
                {ts_expr} AS timestamp,
                CAST({sig} AS VARCHAR) AS signal_name,
                {val} AS value
                {unit_select}
                {pgn_select}
                {spn_select}
            FROM {table}
            {where}
            ORDER BY timestamp
            LIMIT {int(row_limit)}
        """
    else:
        query = f"""
            SELECT
                time_bucket(INTERVAL {_quote_literal(aggregation)}, {ts_expr}) AS timestamp,
                CAST({sig} AS VARCHAR) AS signal_name,
                AVG({val}) AS value
                {optional_select}
            FROM {table}
            {where}
            GROUP BY 1, 2
            ORDER BY timestamp, signal_name
            LIMIT {int(row_limit)}
        """
    return con.execute(query).fetchdf()


def query_wide_data(
    paths: tuple[str, ...],
    ts_col: str,
    ts_mode: str,
    selected_signals: list[str],
    start_ts: Optional[pd.Timestamp],
    end_ts: Optional[pd.Timestamp],
    filters: dict[str, list[str]],
    aggregation: str,
    row_limit: int,
) -> pd.DataFrame:
    con = duckdb.connect(database=":memory:")
    table = _read_parquet_expr(list(paths))
    ts_expr = timestamp_expression(ts_col, ts_mode)
    where = where_clause(ts_expr, start_ts, end_ts, filters)

    if aggregation == "raw":
        signal_select = ", ".join(_quote_identifier(s) for s in selected_signals)
        query = f"""
            SELECT {ts_expr} AS timestamp, {signal_select}
            FROM {table}
            {where}
            ORDER BY timestamp
            LIMIT {int(row_limit)}
        """
    else:
        signal_select = ", ".join(f"AVG(TRY_CAST({_quote_identifier(s)} AS DOUBLE)) AS {_quote_identifier(s)}" for s in selected_signals)
        query = f"""
            SELECT time_bucket(INTERVAL {_quote_literal(aggregation)}, {ts_expr}) AS timestamp, {signal_select}
            FROM {table}
            {where}
            GROUP BY 1
            ORDER BY timestamp
            LIMIT {int(row_limit)}
        """
    wide = con.execute(query).fetchdf()
    if wide.empty:
        return pd.DataFrame(columns=["timestamp", "signal_name", "value"])
    return wide.melt(id_vars=["timestamp"], value_vars=selected_signals, var_name="signal_name", value_name="value").dropna(subset=["value"])


def detect_layout(schema: pd.DataFrame) -> dict[str, object]:
    columns = schema["column_name"].astype(str).tolist()
    types = dict(zip(schema["column_name"].astype(str), schema["column_type"].astype(str)))
    ts_col = _guess_timestamp(columns)
    signal_col = _first_existing(columns, SIGNAL_CANDIDATES)
    value_col = _first_existing(columns, VALUE_CANDIDATES)
    unit_col = _first_existing(columns, UNIT_CANDIDATES)
    vehicle_col = _first_existing(columns, VEHICLE_CANDIDATES)
    trip_col = _first_existing(columns, TRIP_CANDIDATES)
    pgn_col = _first_existing(columns, PGN_CANDIDATES)
    spn_col = _first_existing(columns, SPN_CANDIDATES)

    metadata_cols = {c for c in [ts_col, signal_col, value_col, unit_col, vehicle_col, trip_col, pgn_col, spn_col] if c}
    numeric_cols = [
        c
        for c in columns
        if c not in metadata_cols and any(_normalize_type(types.get(c, "")).startswith(t) for t in NUMERIC_TYPES)
    ]
    layout = "long" if signal_col and value_col else "wide"
    return {
        "columns": columns,
        "types": types,
        "layout": layout,
        "timestamp_col": ts_col,
        "signal_col": signal_col,
        "value_col": value_col,
        "unit_col": unit_col,
        "vehicle_col": vehicle_col,
        "trip_col": trip_col,
        "pgn_col": pgn_col,
        "spn_col": spn_col,
        "numeric_cols": numeric_cols,
    }


def render_plot(df: pd.DataFrame, max_points: int, title: str = "J1939 signalen over tijd") -> None:
    if df.empty:
        st.warning("Geen data gevonden voor deze selectie.")
        return
    if len(df) > max_points:
        df = df.sort_values("timestamp").iloc[:: max(1, len(df) // max_points)]
        st.info(f"Grafiek gedownsampled naar ongeveer {len(df):,} punten. Verhoog de aggregatie voor een nauwkeuriger beeld.")
    hover = [c for c in ["unit", "pgn", "spn"] if c in df.columns]
    fig = px.line(
        df.sort_values("timestamp"),
        x="timestamp",
        y="value",
        color="signal_name",
        hover_data=hover,
        markers=False,
        title=title,
    )
    fig.update_layout(height=650, legend_title_text="Signaal", xaxis_title="Tijd", yaxis_title="Waarde")
    st.plotly_chart(fig, use_container_width=True)


def main() -> None:
    st.set_page_config(page_title="J1939 Parquet Dashboard", page_icon="🚚", layout="wide")
    st.title("J1939 Parquet Dashboard")
    st.caption("Prototype: Azure Blob / lokale Parquet -> DuckDB -> Streamlit -> Plotly | globale signaalselectie over alle berichten")

    with st.sidebar:
        st.header("Data bron")
        source = st.radio("Bron", ["Azure Blob", "Lokale map/bestand"], horizontal=False)

        selected_files: list[str] = []
        if source == "Azure Blob":
            profiles = get_storage_profiles()
            profile_labels = [p["label"] for p in profiles] + ["Handmatig / tijdelijk"]
            selected_profile_label = st.selectbox(
                "Opslagaccount / container",
                profile_labels,
                help="Kies een vooraf ingesteld opslagprofiel. Extra profielen configureer je in Streamlit Secrets onder [storage_accounts.<naam>]",
            )

            if selected_profile_label == "Handmatig / tijdelijk":
                connection_string = st.text_input(
                    "Azure Storage connection string",
                    value="",
                    type="password",
                    help="Gebruik dit wanneer de container private is.",
                )
                container_url = st.text_input(
                    "Azure container-URL of SAS-URL",
                    value=FIXED_AZURE_CONTAINER_URL,
                    help="Bij publieke containers of SAS-URL's kan de app rechtstreeks via deze URL verbinden.",
                )
                container = st.text_input(
                    "Containernaam bij connection string",
                    value=_container_name_from_url(container_url) or FIXED_AZURE_CONTAINER_NAME,
                )
                base_prefix_default = ""
            else:
                selected_profile = profiles[profile_labels.index(selected_profile_label)]
                st.markdown("**Gekozen opslagprofiel**")
                st.caption(f"Profiel: `{selected_profile['label']}`")
                if selected_profile.get("container_url"):
                    st.code(selected_profile["container_url"], language="text")
                connection_string = selected_profile.get("connection_string", "")
                container_url = selected_profile.get("container_url", "")
                container = selected_profile.get("container", "") or _container_name_from_url(container_url)
                base_prefix_default = selected_profile.get("prefix", "")
                if connection_string:
                    st.success("Connection string gevonden in Secrets/omgeving.")
                else:
                    st.info("Geen connection string in dit profiel. De app probeert publieke/SAS-toegang via de container-URL.")
                st.caption(f"Container bij connection string: `{container or '- niet ingevuld -'}`")

                with st.expander("Geavanceerd: profiel tijdelijk overschrijven"):
                    override_connection_string = st.text_input(
                        "Andere connection string",
                        value="",
                        type="password",
                        help="Alleen invullen als je dit profiel tijdelijk met andere credentials wil testen.",
                    )
                    override_container_url = st.text_input(
                        "Andere Azure container-URL",
                        value="",
                        help="Alleen invullen als je tijdelijk een andere container of SAS-URL wil gebruiken.",
                    )
                    override_container = st.text_input(
                        "Andere containernaam",
                        value="",
                        help="Alleen nodig wanneer je een andere connection string/container wil gebruiken.",
                    )
                    if override_connection_string.strip():
                        connection_string = override_connection_string.strip()
                    if override_container_url.strip():
                        container_url = override_container_url.strip()
                    if override_container.strip():
                        container = override_container.strip()

            base_prefix = st.text_input(
                "Basis-prefix",
                value=base_prefix_default,
                help="Optioneel basispad binnen de container. Laat leeg om vanaf de container-root te zoeken.",
            )
            if st.button("Scan container", use_container_width=True):
                st.cache_data.clear()
            if container_url or (connection_string and container):
                try:
                    device_folders = list_azure_top_level_folders(connection_string, container, base_prefix, container_url)
                    device_options = ["Alle devices / applicaties"] + device_folders
                    selected_device = st.selectbox(
                        "Device / applicatie",
                        device_options,
                        help="Dit zijn de eerste mapnamen binnen de basis-prefix. Kies er één om alleen die data te laden.",
                    )
                    effective_prefix = (
                        normalize_blob_prefix(base_prefix)
                        if selected_device == "Alle devices / applicaties"
                        else join_blob_prefix(base_prefix, selected_device)
                    )
                    st.caption(f"Scant prefix: `{effective_prefix or '<container root>'}`")

                    blobs = list_azure_parquet_blobs(connection_string, container, effective_prefix, container_url)
                    if not blobs:
                        st.warning("Geen Parquet blobs gevonden voor deze device/applicatie-selectie.")
                    else:
                        st.success(f"{len(blobs)} Parquet-bestand(en) gevonden onder deze device/applicatie.")
                        st.caption(
                            "De app gebruikt standaard alle Parquet-bestanden onder deze selectie, "
                            "zodat de signaallijst signalen uit alle berichten bevat."
                        )
                        with st.expander("Performance-instellingen", expanded=False):
                            max_blobs_to_load = st.number_input(
                                "Max Parquet-bestanden laden (0 = alle)",
                                min_value=0,
                                max_value=max(1, len(blobs)),
                                value=0,
                                step=1,
                                help=(
                                    "Laat 0 staan om alle bestanden te gebruiken. "
                                    "Zet tijdelijk lager als het prototype te traag wordt."
                                ),
                            )
                        selected_blobs = blobs if int(max_blobs_to_load) == 0 else blobs[: int(max_blobs_to_load)]
                        st.caption(f"Wordt geladen: {len(selected_blobs)} van {len(blobs)} Parquet-bestand(en).")
                        with st.spinner("Parquet-bestanden cachen voor globale signaaldetectie..."):
                            selected_files = download_blobs_to_cache(connection_string, container, container_url, tuple(selected_blobs))
                except Exception as exc:
                    st.error(f"Azure fout: {exc}")
                    st.info("Controleer of de container publiek leesbaar is, of gebruik een container-URL met SAS-token of een connection string.")
        else:
            sample_path = str(SAMPLE_DIR)
            local_path = st.text_input("Lokale map of Parquet-bestand", value=sample_path)
            selected_files = list_local_parquet_files(local_path)
            if not selected_files:
                st.warning("Geen lokale Parquet-bestanden gevonden. Genereer sampledata met scripts/generate_sample_data.py.")

    if not selected_files:
        st.info("Kies een Azure container/prefix of een lokale map met Parquet-bestanden.")
        st.stop()

    paths = tuple(selected_files)
    try:
        schema = get_schema(paths)
    except Exception as exc:
        st.error(f"Kon schema niet lezen: {exc}")
        st.stop()

    detected = detect_layout(schema)
    columns = detected["columns"]

    with st.sidebar:
        st.header("Schema instellingen")
        layout_options = ["long", "wide"]
        layout = st.selectbox("Data layout", layout_options, index=layout_options.index(str(detected["layout"])))
        ts_col = st.selectbox("Timestamp kolom", columns, index=columns.index(detected["timestamp_col"]) if detected["timestamp_col"] in columns else 0)
        ts_mode = st.selectbox(
            "Timestamp type",
            ["timestamp", "epoch_s", "epoch_ms", "epoch_us"],
            index=0,
            help="Gebruik epoch_ms als je timestamp in milliseconden sinds Unix epoch staat.",
        )

        signal_col = value_col = unit_col = pgn_col = spn_col = None
        if layout == "long":
            signal_col = st.selectbox(
                "Signaalkolom",
                columns,
                index=columns.index(detected["signal_col"]) if detected["signal_col"] in columns else 0,
            )
            value_col = st.selectbox(
                "Waardekolom",
                columns,
                index=columns.index(detected["value_col"]) if detected["value_col"] in columns else 0,
            )
            unit_col = st.selectbox("Unit kolom", ["- geen -"] + columns, index=(["- geen -"] + columns).index(detected["unit_col"]) if detected["unit_col"] in columns else 0)
            unit_col = None if unit_col == "- geen -" else unit_col
            pgn_col = st.selectbox("PGN kolom", ["- geen -"] + columns, index=(["- geen -"] + columns).index(detected["pgn_col"]) if detected["pgn_col"] in columns else 0)
            pgn_col = None if pgn_col == "- geen -" else pgn_col
            spn_col = st.selectbox("SPN kolom", ["- geen -"] + columns, index=(["- geen -"] + columns).index(detected["spn_col"]) if detected["spn_col"] in columns else 0)
            spn_col = None if spn_col == "- geen -" else spn_col

    vehicle_col = detected["vehicle_col"] if detected["vehicle_col"] in columns else None
    trip_col = detected["trip_col"] if detected["trip_col"] in columns else None
    filters = build_filters_ui(paths, vehicle_col, trip_col)

    with st.sidebar:
        st.header("Visualisatie")
        aggregation = st.selectbox("Aggregatie", ["raw", "1 second", "10 seconds", "1 minute", "5 minutes"], index=1)
        row_limit = st.number_input("Max rijen ophalen", min_value=1000, max_value=2_000_000, value=DEFAULT_ROW_LIMIT, step=1000)
        max_plot_points = st.number_input("Max punten in grafiek", min_value=1000, max_value=200_000, value=50_000, step=1000)

    left, right = st.columns([2, 1])
    with left:
        st.subheader("Bestanden en schema")
        st.write(f"Geselecteerde Parquet-bestanden: **{len(selected_files)}**")
        with st.expander("Schema bekijken"):
            st.dataframe(schema, use_container_width=True)
    with right:
        st.subheader("Gedetecteerde layout")
        st.json({k: v for k, v in detected.items() if k not in {"types", "columns", "numeric_cols"}}, expanded=False)

    try:
        min_ts, max_ts = get_min_max_timestamp(paths, ts_col, ts_mode)
    except Exception as exc:
        st.warning(f"Kon timestamp range niet bepalen: {exc}")
        min_ts, max_ts = None, None

    st.subheader("Selectie")
    time_col1, time_col2 = st.columns(2)
    start_ts = end_ts = None
    if min_ts is not None and max_ts is not None and not pd.isna(min_ts) and not pd.isna(max_ts):
        with time_col1:
            start_date = st.date_input("Startdatum", value=min_ts.date(), min_value=min_ts.date(), max_value=max_ts.date())
            start_time = st.time_input("Starttijd", value=min_ts.time().replace(microsecond=0))
        with time_col2:
            end_date = st.date_input("Einddatum", value=max_ts.date(), min_value=min_ts.date(), max_value=max_ts.date())
            end_time = st.time_input("Eindtijd", value=max_ts.time().replace(microsecond=0))
        start_ts = pd.Timestamp.combine(start_date, start_time)
        end_ts = pd.Timestamp.combine(end_date, end_time)
        st.caption(f"Beschikbare tijdsrange: {min_ts} tot {max_ts}")

    if layout == "long":
        assert signal_col and value_col
        try:
            signals = long_signal_options(paths, signal_col)
        except Exception as exc:
            st.error(f"Kon signalen niet lezen: {exc}")
            st.stop()
    else:
        signals = list(detected["numeric_cols"])

    if not signals:
        st.error("Geen signalen gevonden. Controleer de layout en kolominstellingen.")
        st.stop()

    st.caption(f"Globale signaallijst: {len(signals)} signaal/signalen gevonden in de geselecteerde logbestanden.")

    st.subheader("Grafieken")
    graph_count = st.number_input(
        "Aantal grafieken",
        min_value=1,
        max_value=6,
        value=1,
        step=1,
        help="Maak meerdere grafieken als signalen verschillende eenheden of schalen hebben.",
    )

    graph_selections: list[tuple[str, list[str]]] = []
    for graph_index in range(int(graph_count)):
        default_for_graph = signals[: min(5, len(signals))] if graph_index == 0 else []
        chosen = st.multiselect(
            f"Signalen voor grafiek {graph_index + 1}",
            signals,
            default=default_for_graph,
            key=f"signals_graph_{graph_index}",
            help="Deze lijst bevat signalen uit alle berichten in de geselecteerde logbestanden.",
        )
        if chosen:
            graph_selections.append((f"Grafiek {graph_index + 1}", chosen))

    if not graph_selections:
        st.info("Selecteer minstens een signaal in minstens één grafiek.")
        st.stop()

    selected_signal_set = {signal for _, selected in graph_selections for signal in selected}
    selected_signals = [signal for signal in signals if signal in selected_signal_set]

    run = st.button("Dashboard laden", type="primary", use_container_width=True)
    if not run:
        st.stop()

    with st.spinner("Data ophalen en plotten..."):
        try:
            if layout == "long":
                df = query_long_data(
                    paths=paths,
                    ts_col=ts_col,
                    ts_mode=ts_mode,
                    signal_col=signal_col,
                    value_col=value_col,
                    unit_col=unit_col,
                    pgn_col=pgn_col,
                    spn_col=spn_col,
                    selected_signals=selected_signals,
                    start_ts=start_ts,
                    end_ts=end_ts,
                    filters=filters,
                    aggregation=aggregation,
                    row_limit=int(row_limit),
                )
            else:
                df = query_wide_data(
                    paths=paths,
                    ts_col=ts_col,
                    ts_mode=ts_mode,
                    selected_signals=selected_signals,
                    start_ts=start_ts,
                    end_ts=end_ts,
                    filters=filters,
                    aggregation=aggregation,
                    row_limit=int(row_limit),
                )
        except Exception as exc:
            st.error(f"Query fout: {exc}")
            st.stop()

    metrics = st.columns(4)
    metrics[0].metric("Rijen", f"{len(df):,}")
    metrics[1].metric("Signalen", f"{df['signal_name'].nunique() if not df.empty else 0:,}")
    metrics[2].metric("Start", str(df["timestamp"].min()) if not df.empty else "-")
    metrics[3].metric("Einde", str(df["timestamp"].max()) if not df.empty else "-")

    for graph_title, graph_signals in graph_selections:
        graph_df = df[df["signal_name"].astype(str).isin(graph_signals)].copy()
        if int(graph_count) > 1:
            st.subheader(graph_title)
        render_plot(graph_df, int(max_plot_points), title=f"{graph_title}: geselecteerde J1939-signalen")

    st.subheader("Data preview")
    st.dataframe(df.head(1000), use_container_width=True)
    csv = df.to_csv(index=False).encode("utf-8")
    st.download_button("Download selectie als CSV", data=csv, file_name="j1939_selection.csv", mime="text/csv")


if __name__ == "__main__":
    main()
