import logging
import re
from typing import Any

from pymongo import ASCENDING, DESCENDING, TEXT
from pymongo.collection import Collection
from pymongo.errors import OperationFailure

from .database import BackendDatabase

SEASON_MATCH_PATTERN = re.compile(r"^pl_matches_\d{4}_\d{4}$")
SEASON_TABLE_PATTERN = re.compile(r"^pl_table_\d{4}_\d{4}$")
WC_MATCH_PATTERN = re.compile(r"^wc_matches_\d{4}$")
WC_STANDINGS_PATTERN = re.compile(r"^wc_standings_\d{4}$")
WC_LIVE_STANDINGS_PATTERN = re.compile(r"^live_wc_standings_\d{4}$")


def _index_matches(
    index_meta: dict[str, Any],
    keys: list[tuple[str, int]],
    unique: bool,
    partial_filter_expression: dict[str, Any] | None,
) -> bool:
    existing_keys = index_meta.get("key")
    existing_unique = bool(index_meta.get("unique", False))
    existing_partial = index_meta.get("partialFilterExpression")

    if existing_keys != keys:
        return False
    if existing_partial != partial_filter_expression:
        return False
    # A unique index satisfies a non-unique ensure on the same keys.
    return not (unique and not existing_unique)


def _keys_match(index_meta: dict[str, Any], keys: list[tuple[str, int]]) -> bool:
    return index_meta.get("key") == keys


def _drop_index_if_present(collection: Collection[dict[str, object]], index_name: str) -> None:
    if index_name not in collection.index_information():
        return

    try:
        collection.drop_index(index_name)
        logging.info(f"Dropped index {index_name} on {collection.full_name}")
    except OperationFailure as ex:
        logging.warning(
            f"Failed to drop index {index_name} on {collection.full_name}: {ex}"
        )


def _ensure_index(
    collection: Collection[dict[str, object]],
    keys: list[tuple[str, int]],
    *,
    unique: bool = False,
    partial_filter_expression: dict[str, Any] | None = None,
) -> None:
    # Reuse equivalent existing indexes regardless of name to avoid name conflicts.
    existing_indexes = collection.index_information()

    for index_meta in existing_indexes.values():
        if _index_matches(index_meta, keys, unique, partial_filter_expression):
            return

    # If an index already exists on the same key pattern with different options,
    # treat startup ensure as satisfied and keep the process non-fatal.
    for index_name, index_meta in existing_indexes.items():
        if not _keys_match(index_meta, keys):
            continue

        existing_unique = bool(index_meta.get("unique", False))
        existing_partial = index_meta.get("partialFilterExpression")

        if partial_filter_expression != existing_partial:
            logging.info(
                "Index %s.%s matches keys %s but partialFilterExpression differs; "
                "requested ensure skipped",
                collection.full_name,
                index_name,
                keys,
            )
        elif unique and not existing_unique:
            logging.warning(
                "Index %s.%s matches keys %s but is not unique; requested unique "
                "index ensure skipped",
                collection.full_name,
                index_name,
                keys,
            )

        return

    try:
        create_kwargs: dict[str, Any] = {"unique": unique}
        if partial_filter_expression is not None:
            create_kwargs["partialFilterExpression"] = partial_filter_expression

        collection.create_index(keys, **create_kwargs)
    except OperationFailure as ex:
        # If an equivalent index already exists under another name, keep startup non-fatal.
        if ex.code in (85, 86):
            logging.warning(
                f"Skipping create_index for {collection.full_name} on {keys}: {ex}"
            )
            return

        raise


def _index_has_text_keys(index_meta: dict[str, Any]) -> bool:
    """Return True when an index metadata payload represents a text index."""

    existing_keys = index_meta.get("key")
    if not isinstance(existing_keys, list):
        return False

    for key_pair in existing_keys:
        if not isinstance(key_pair, (list, tuple)) or len(key_pair) != 2:
            continue
        if str(key_pair[1]).lower() == "text":
            return True

    return False


def _text_index_satisfies_request(
    index_meta: dict[str, Any],
    keys: list[tuple[str, str]],
    *,
    default_language: str,
    weights: dict[str, int] | None,
) -> bool:
    """Return True when an existing text index matches the requested definition.

    MongoDB stores text indexes internally as ``_fts`` / ``_ftsx`` keys, so callers
    should compare weights and language rather than the requested field keys.
    """

    if not _index_has_text_keys(index_meta):
        return False

    if index_meta.get("default_language", "english") != default_language:
        return False

    if isinstance(weights, dict) and len(weights) > 0:
        return index_meta.get("weights") == weights

    expected_fields = {
        field for field, index_type in keys if str(index_type).lower() == "text"
    }
    existing_weights = index_meta.get("weights")
    if not isinstance(existing_weights, dict):
        return False

    return expected_fields.issubset(existing_weights.keys())


def _ensure_text_index(
    collection: Collection[dict[str, object]],
    keys: list[tuple[str, str]],
    *,
    default_language: str = "english",
    weights: dict[str, int] | None = None,
) -> None:
    """Ensure a text index exists, reusing compatible existing definitions."""

    existing_indexes = collection.index_information()

    for index_meta in existing_indexes.values():
        if _text_index_satisfies_request(
            index_meta,
            keys,
            default_language=default_language,
            weights=weights,
        ):
            return

    for index_name, index_meta in existing_indexes.items():
        if not _index_has_text_keys(index_meta):
            continue

        logging.warning(
            "Text index already exists on %s as %s with incompatible definition; requested text index ensure skipped",
            collection.full_name,
            index_name,
        )
        return

    try:
        create_kwargs: dict[str, Any] = {
            "default_language": default_language,
        }
        if isinstance(weights, dict) and len(weights) > 0:
            create_kwargs["weights"] = weights

        collection.create_index(keys, **create_kwargs)
    except OperationFailure as ex:
        if ex.code in (85, 86):
            logging.warning(
                "Skipping create_index for %s on %s: %s",
                collection.full_name,
                keys,
                ex,
            )
            return

        raise


def ensure_backend_indexes() -> None:
    """Create/ensure required indexes for backend and website query paths.

    This function is intentionally additive-only and must be safe to run at startup.
    """
    database = BackendDatabase()

    # web_database indexes (site + shared football app data)
    database.set_database("web_database")

    football_push = database.get_collection("football_push_subscriptions")
    if football_push is not None:
        _ensure_index(football_push, [("subscription.endpoint", ASCENDING)], unique=True)
        _ensure_index(football_push, [("team_ids", ASCENDING)])

    sensor_data = database.get_collection("sensor_data")
    if sensor_data is not None:
        # The descending index is unique and serves both latest-row and ascending
        # range reads. The ascending copy only doubled index maintenance.
        _drop_index_if_present(sensor_data, "device_name_1_timestamp_1")
        _ensure_index(sensor_data, [("device_name", ASCENDING), ("timestamp", DESCENDING)])

    # Premier League database indexes
    database.set_database("pl_database")
    if database.current_db is not None:
        for collection_name in database.current_db.list_collection_names():
            if SEASON_MATCH_PATTERN.match(collection_name):
                season_matches = database.get_collection(collection_name)
                if season_matches is None:
                    continue

                _ensure_index(season_matches, [("id", ASCENDING)], unique=True)
                _ensure_index(season_matches, [("utc_date", ASCENDING)])
                _ensure_index(
                    season_matches,
                    [("home_team.id", ASCENDING), ("utc_date", ASCENDING)],
                )
                _ensure_index(
                    season_matches,
                    [("away_team.id", ASCENDING), ("utc_date", ASCENDING)],
                )

            if SEASON_TABLE_PATTERN.match(collection_name):
                season_table = database.get_collection(collection_name)
                if season_table is None:
                    continue

                _ensure_index(season_table, [("team.id", ASCENDING)], unique=True)
                _ensure_index(season_table, [("position", ASCENDING)])

    live_pl_table = database.get_collection("live_pl_table")
    if live_pl_table is not None:
        _ensure_index(live_pl_table, [("team.id", ASCENDING)], unique=True)
        _ensure_index(live_pl_table, [("position", ASCENDING)])

    team_primary_colours = database.get_collection("pl_team_primary_colours")
    if team_primary_colours is not None:
        _ensure_index(team_primary_colours, [("team_id", ASCENDING)], unique=True)

    # World Cup database indexes
    database.set_database("wc_database")
    if database.current_db is not None:
        for collection_name in database.current_db.list_collection_names():
            if WC_MATCH_PATTERN.match(collection_name):
                wc_matches = database.get_collection(collection_name)
                if wc_matches is None:
                    continue

                _ensure_index(wc_matches, [("id", ASCENDING)], unique=True)
                _ensure_index(wc_matches, [("utc_date", ASCENDING)])
                _ensure_index(wc_matches, [("stage", ASCENDING), ("group", ASCENDING)])
                _ensure_index(
                    wc_matches,
                    [("group", ASCENDING), ("matchday", ASCENDING), ("utc_date", ASCENDING)],
                )

            if WC_STANDINGS_PATTERN.match(collection_name):
                wc_standings = database.get_collection(collection_name)
                if wc_standings is None:
                    continue

                _ensure_index(
                    wc_standings,
                    [("edition", ASCENDING), ("group_slug", ASCENDING)],
                    unique=True,
                )

            if WC_LIVE_STANDINGS_PATTERN.match(collection_name):
                live_wc_standings = database.get_collection(collection_name)
                if live_wc_standings is None:
                    continue

                _ensure_index(
                    live_wc_standings,
                    [("edition", ASCENDING), ("group_slug", ASCENDING)],
                    unique=True,
                )

    # feeds_database indexes
    database.set_database("feeds_database")

    feed_sources = database.get_collection("feed_sources")
    if feed_sources is not None:
        _ensure_index(feed_sources, [("normalized_url", ASCENDING)], unique=True)
        _ensure_index(feed_sources, [("next_refresh_at", ASCENDING)])
        _ensure_index(feed_sources, [("next_retry_at", ASCENDING)])
        _ensure_index(feed_sources, [("force_refresh_requested_at", ASCENDING)])

    feed_articles = database.get_collection("feed_articles")
    if feed_articles is not None:
        _ensure_index(
            feed_articles,
            [("feed_id", ASCENDING), ("canonical_url", ASCENDING)],
            unique=True,
            partial_filter_expression={
                "canonical_url": {"$type": "string"},
            },
        )
        _ensure_index(
            feed_articles,
            [("feed_id", ASCENDING), ("external_id", ASCENDING)],
            unique=True,
            partial_filter_expression={
                "external_id": {"$type": "string"},
            },
        )
        _ensure_index(
            feed_articles,
            [("feed_id", ASCENDING), ("dedupe_key", ASCENDING)],
            unique=True,
        )
        _ensure_index(feed_articles, [("feed_id", ASCENDING), ("published_at", ASCENDING)])
        _ensure_index(feed_articles, [("is_deleted", ASCENDING), ("deleted_at", ASCENDING)])
        _ensure_index(feed_articles, [("_id", ASCENDING), ("feed_id", ASCENDING)])
        _ensure_text_index(
            feed_articles,
            [("title", TEXT), ("summary_html", TEXT)],
            default_language="english",
            weights={"title": 8, "summary_html": 2},
        )

    user_feed_subscriptions = database.get_collection("user_feed_subscriptions")
    if user_feed_subscriptions is not None:
        _ensure_index(
            user_feed_subscriptions,
            [("user_id", ASCENDING), ("feed_id", ASCENDING)],
            unique=True,
        )
        _ensure_index(
            user_feed_subscriptions,
            [("user_id", ASCENDING), ("category_id", ASCENDING)],
        )
        _ensure_index(user_feed_subscriptions, [("feed_id", ASCENDING)])

    feed_categories = database.get_collection("feed_categories")
    if feed_categories is not None:
        _ensure_index(
            feed_categories,
            [("user_id", ASCENDING), ("name", ASCENDING)],
            unique=True,
        )
        _ensure_index(
            feed_categories,
            [("user_id", ASCENDING), ("muted", ASCENDING), ("sort_order", ASCENDING)],
        )
        _ensure_index(feed_categories, [("user_id", ASCENDING), ("color_hex", ASCENDING)])

    user_article_states = database.get_collection("user_article_states")
    if user_article_states is not None:
        _ensure_index(
            user_article_states,
            [("user_id", ASCENDING), ("article_id", ASCENDING)],
            unique=True,
        )
        _ensure_index(
            user_article_states,
            [("user_id", ASCENDING), ("is_read", ASCENDING), ("read_at", DESCENDING)],
        )
        _ensure_index(user_article_states, [("article_id", ASCENDING), ("is_read", ASCENDING)])

    # media indexes
    database.set_database("media")

    media_collection = database.get_collection("media_collection")
    if media_collection is not None:
        _ensure_index(
            media_collection,
            [
                ("conversion_required", ASCENDING),
                ("converted", ASCENDING),
                ("conversion_error", ASCENDING),
                ("deleted", ASCENDING),
                ("end_conversion_time", DESCENDING),
            ],
        )
        _ensure_index(
            media_collection,
            [
                ("conversion_required", ASCENDING),
                ("converted", ASCENDING),
                ("converting", ASCENDING),
                ("conversion_error", ASCENDING),
                ("deleted", ASCENDING),
                ("video_information.format.bit_rate", DESCENDING),
            ],
        )
        _ensure_index(media_collection, [("converting", ASCENDING), ("deleted", ASCENDING)])
        _ensure_index(media_collection, [("copying", ASCENDING), ("deleted", ASCENDING)])
        _ensure_index(media_collection, [("conversion_error", ASCENDING), ("deleted", ASCENDING)])
        _ensure_index(media_collection, [("converted", ASCENDING), ("deleted", ASCENDING)])
        _ensure_index(
            media_collection,
            [("backend_name", ASCENDING), ("converted", ASCENDING), ("deleted", ASCENDING)],
        )
        # Recovery claim polls this once a second. The partial filter keeps the
        # index to the few rows actually mid-overwrite.
        _ensure_index(
            media_collection,
            [("overwrite_in_progress", ASCENDING), ("backend_name", ASCENDING)],
            partial_filter_expression={"overwrite_in_progress": True},
        )

    logging.info("Index ensure completed")


def run_manual_legacy_index_cleanup() -> None:
    """Drop known legacy/redundant indexes.

    This is intentionally NOT called by startup. Run manually when required.
    """
    database = BackendDatabase()

    def _drop_known_indexes(db_name: str, collection_name: str, index_names: list[str]) -> None:
        database.set_database(db_name)
        collection = database.get_collection(collection_name)

        if collection is None:
            return

        existing_names = set(collection.index_information().keys())

        for index_name in index_names:
            if index_name not in existing_names:
                continue

            try:
                collection.drop_index(index_name)
                logging.info(
                    f"Dropped legacy index {index_name} on {db_name}.{collection_name}"
                )
            except Exception as ex:
                logging.error(
                    f"Failed to drop index {index_name} on {db_name}.{collection_name}: {ex}"
                )

    _drop_known_indexes(
        "web_database",
        "sensor_data",
        ["device_name_1_timestamp_1"],
    )

    _drop_known_indexes(
        "web_database",
        "football_push_subscriptions",
        [
            "subscription.endpoint_1",
            "endpoint_1",
        ],
    )

    _drop_known_indexes(
        "media",
        "media_collection",
        [
            "converting_1",
            "copying_1",
            "converted_1",
            "conversion_error_1",
            "deleted_1",
            "backend_name_1",
        ],
    )

    logging.info("Manual legacy index cleanup completed")
