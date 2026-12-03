import os
from typing import Iterable, Optional, Tuple

from modules.pipeline_types import (
    DatabaseError,
    InvalidStateTransitionError,
    RecordNotFoundError,
    VideoStatus,
)
from utils.config import BaseConfig
from utils.logger import setup_logger
from utils.video_id import validate_video_id

try:
    import psycopg2
except ImportError:  # pragma: no cover - optional in pure offline test environments
    psycopg2 = None

logger = setup_logger(
    name="DbOperator",
    log_file=os.path.join(BaseConfig.LOCAL_BASE_DIR, "logs", "db_operator.log"),
)


def _status_str(status) -> str:
    return status.value if isinstance(status, VideoStatus) else str(status)


class DbOperator:
    def __init__(self):
        pass

    @classmethod
    def insert_video_info(cls, video_info) -> bool:
        cursor = None
        conn = None
        payload = (
            video_info.__dict__
            if hasattr(video_info, "__dict__") and not isinstance(video_info, dict)
            else video_info
        )
        # Validate before opening a connection, including direct adapter callers.
        payload = dict(payload)
        payload["id"] = validate_video_id(payload.get("id"))
        try:
            cursor, conn = cls.conn_db()
            insert_query = """
                INSERT INTO video_info (
                    id, url, title, description, status, uploader,
                    uploader_id, channel, channel_id, duration, duration_string, view_count, playlist, playlist_id,
                    playlist_title, playlist_index, last_playlist_index
                ) VALUES (
                    %(id)s, %(url)s, %(title)s, %(description)s,
                    %(status)s, %(uploader)s, %(uploader_id)s, %(channel)s, %(channel_id)s, %(duration)s,
                    %(duration_string)s, %(view_count)s, %(playlist)s, %(playlist_id)s, %(playlist_title)s,
                    %(playlist_index)s, %(last_playlist_index)s
                )
                ON CONFLICT (id) DO NOTHING;
            """
            cursor.execute(insert_query, payload)
            conn.commit()
            inserted = cursor.rowcount > 0
            video_id = payload.get("id") if isinstance(payload, dict) else None
            logger.info(f"Inserted video {video_id}: inserted={inserted}")
            return inserted
        except DatabaseError:
            cls._safe_rollback(conn)
            raise
        except Exception as exc:
            cls._safe_rollback(conn)
            logger.error(f"Error inserting video info: {exc}")
            raise DatabaseError(f"Error inserting video info: {exc}") from exc
        finally:
            cls.close_db(cursor, conn)

    @classmethod
    def query_video_info_by_id(cls, video_id) -> Optional[dict]:
        query = "SELECT * FROM video_info WHERE id = %s;"
        cursor = None
        conn = None
        try:
            cursor, conn = cls.conn_db()
            cursor.execute(query, (video_id,))
            result = cursor.fetchone()
            if result:
                column_names = [desc[0] for desc in cursor.description]
                return dict(zip(column_names, result))
            return None
        except DatabaseError:
            raise
        except Exception as exc:
            logger.error(f"Error querying video by id {video_id}: {exc}")
            raise DatabaseError(f"Error querying video by id {video_id}: {exc}") from exc
        finally:
            cls.close_db(cursor, conn)

    @classmethod
    def update_video_status_by_id(
        cls,
        video_id,
        status,
        *,
        allowed_from_statuses: Optional[Iterable] = None,
        last_error: Optional[str] = None,
    ) -> None:
        target_status = _status_str(status)
        cursor = None
        conn = None
        try:
            cursor, conn = cls.conn_db()
            if allowed_from_statuses is not None:
                allowed = [_status_str(s) for s in allowed_from_statuses]
                query = (
                    "UPDATE video_info "
                    "SET status = %s, last_error = %s, updated_at = CURRENT_TIMESTAMP "
                    "WHERE id = %s AND status = ANY(%s);"
                )
                cursor.execute(query, (target_status, last_error, video_id, allowed))
                if cursor.rowcount == 0:
                    current_status = cls._fetch_current_status(cursor, video_id)
                    cls._safe_rollback(conn)
                    if current_status is None:
                        raise RecordNotFoundError(f"No record found with video ID: {video_id}")
                    raise InvalidStateTransitionError(
                        f"Cannot transition video {video_id} from '{current_status}' to '{target_status}'"
                    )
            else:
                query = (
                    "UPDATE video_info "
                    "SET status = %s, last_error = %s, updated_at = CURRENT_TIMESTAMP "
                    "WHERE id = %s;"
                )
                cursor.execute(query, (target_status, last_error, video_id))
                if cursor.rowcount == 0:
                    cls._safe_rollback(conn)
                    raise RecordNotFoundError(f"No record found with video ID: {video_id}")
            conn.commit()
            logger.info(f"Status updated to '{target_status}' for video ID: {video_id}")
        except (RecordNotFoundError, InvalidStateTransitionError, DatabaseError):
            cls._safe_rollback(conn)
            raise
        except Exception as exc:
            cls._safe_rollback(conn)
            logger.error(f"Error updating status for video ID {video_id}: {exc}")
            raise DatabaseError(f"Error updating status for video ID {video_id}: {exc}") from exc
        finally:
            cls.close_db(cursor, conn)

    @classmethod
    def update_vide_status_by_id(cls, video_id, status):
        cls.update_video_status_by_id(video_id, status)

    @classmethod
    def update_translated_content_by_id(
        cls, video_id, title_zh, description_zh, title_bili, description_bili, local_path
    ):
        query = (
            "UPDATE video_info "
            "SET title_zh = %s, description_zh = %s, title_bili = %s, description_bili = %s, "
            "local_path = %s, updated_at = CURRENT_TIMESTAMP "
            "WHERE id = %s;"
        )
        cursor = None
        conn = None
        try:
            cursor, conn = cls.conn_db()
            cursor.execute(
                query,
                (title_zh, description_zh, title_bili, description_bili, local_path, video_id),
            )
            if cursor.rowcount == 0:
                cls._safe_rollback(conn)
                raise RecordNotFoundError(f"No record found with video ID: {video_id}")
            conn.commit()
            logger.info(f"Translated content updated for video ID: {video_id}")
        except (RecordNotFoundError, DatabaseError):
            cls._safe_rollback(conn)
            raise
        except Exception as exc:
            cls._safe_rollback(conn)
            logger.error(f"Error updating translated content for video ID {video_id}: {exc}")
            raise DatabaseError(
                f"Error updating translated content for video ID {video_id}: {exc}"
            ) from exc
        finally:
            cls.close_db(cursor, conn)

    @classmethod
    def save_translation_result(
        cls, video_id, title_zh, description_zh, title_bili, description_bili, local_path
    ) -> None:
        allowed = [VideoStatus.FETCHED.value, VideoStatus.TRANSLATED.value]
        query = (
            "UPDATE video_info "
            "SET title_zh = %s, description_zh = %s, title_bili = %s, description_bili = %s, "
            "local_path = %s, status = %s, last_error = NULL, updated_at = CURRENT_TIMESTAMP "
            "WHERE id = %s AND status = ANY(%s);"
        )
        cursor = None
        conn = None
        try:
            cursor, conn = cls.conn_db()
            cursor.execute(
                query,
                (
                    title_zh,
                    description_zh,
                    title_bili,
                    description_bili,
                    local_path,
                    VideoStatus.TRANSLATED.value,
                    video_id,
                    allowed,
                ),
            )
            if cursor.rowcount == 0:
                current_status = cls._fetch_current_status(cursor, video_id)
                cls._safe_rollback(conn)
                if current_status is None:
                    raise RecordNotFoundError(f"No record found with video ID: {video_id}")
                raise InvalidStateTransitionError(
                    f"Cannot save translation for video {video_id} from status '{current_status}'"
                )
            conn.commit()
            logger.info(f"Saved translation atomically for video ID: {video_id}")
        except (RecordNotFoundError, InvalidStateTransitionError, DatabaseError):
            cls._safe_rollback(conn)
            raise
        except Exception as exc:
            cls._safe_rollback(conn)
            logger.error(f"Error saving translation for video ID {video_id}: {exc}")
            raise DatabaseError(f"Error saving translation for video ID {video_id}: {exc}") from exc
        finally:
            cls.close_db(cursor, conn)

    @classmethod
    def mark_video_downloaded(cls, video_id) -> None:
        cls.update_video_status_by_id(
            video_id,
            VideoStatus.DOWNLOADED.value,
            allowed_from_statuses=[VideoStatus.TRANSLATED.value, VideoStatus.DOWNLOADED.value],
            last_error=None,
        )

    @classmethod
    def try_claim_upload_intent(cls, video_id) -> Tuple[bool, str]:
        query = (
            "UPDATE video_info "
            "SET status = %s, last_error = NULL, updated_at = CURRENT_TIMESTAMP "
            "WHERE id = %s AND status = %s;"
        )
        cursor = None
        conn = None
        try:
            cursor, conn = cls.conn_db()
            cursor.execute(
                query,
                (VideoStatus.UPLOADING.value, video_id, VideoStatus.DOWNLOADED.value),
            )
            if cursor.rowcount > 0:
                conn.commit()
                logger.info(f"Claimed upload intent for video ID: {video_id}")
                return True, VideoStatus.UPLOADING.value
            current_status = cls._fetch_current_status(cursor, video_id)
            cls._safe_rollback(conn)
            if current_status is None:
                raise RecordNotFoundError(f"No record found with video ID: {video_id}")
            return False, current_status
        except (RecordNotFoundError, DatabaseError):
            cls._safe_rollback(conn)
            raise
        except Exception as exc:
            cls._safe_rollback(conn)
            logger.error(f"Error claiming upload intent for video ID {video_id}: {exc}")
            raise DatabaseError(
                f"Error claiming upload intent for video ID {video_id}: {exc}"
            ) from exc
        finally:
            cls.close_db(cursor, conn)

    @classmethod
    def claim_upload_intent(cls, video_id) -> str:
        _, status = cls.try_claim_upload_intent(video_id)
        return status

    @classmethod
    def mark_upload_succeeded(cls, video_id, platform_video_id: str) -> None:
        query = (
            "UPDATE video_info "
            "SET status = %s, platform_video_id = %s, last_error = NULL, updated_at = CURRENT_TIMESTAMP "
            "WHERE id = %s AND status = %s;"
        )
        cursor = None
        conn = None
        try:
            cursor, conn = cls.conn_db()
            cursor.execute(
                query,
                (
                    VideoStatus.UPLOADED.value,
                    platform_video_id,
                    video_id,
                    VideoStatus.UPLOADING.value,
                ),
            )
            if cursor.rowcount == 0:
                current_status = cls._fetch_current_status(cursor, video_id)
                cls._safe_rollback(conn)
                if current_status is None:
                    raise RecordNotFoundError(f"No record found with video ID: {video_id}")
                raise InvalidStateTransitionError(
                    f"Cannot mark upload succeeded for video {video_id} from status '{current_status}'"
                )
            conn.commit()
            logger.info(
                f"Marked upload succeeded for video ID: {video_id}, platform_video_id={platform_video_id}"
            )
        except (RecordNotFoundError, InvalidStateTransitionError, DatabaseError):
            cls._safe_rollback(conn)
            raise
        except Exception as exc:
            cls._safe_rollback(conn)
            logger.error(f"Error marking upload succeeded for video ID {video_id}: {exc}")
            raise DatabaseError(
                f"Error marking upload succeeded for video ID {video_id}: {exc}"
            ) from exc
        finally:
            cls.close_db(cursor, conn)

    @classmethod
    def mark_upload_uncertain(cls, video_id, error_message: str) -> None:
        cls.update_video_status_by_id(
            video_id,
            VideoStatus.UPLOAD_UNCERTAIN.value,
            allowed_from_statuses=[
                VideoStatus.UPLOADING.value,
                VideoStatus.UPLOAD_UNCERTAIN.value,
            ],
            last_error=error_message,
        )

    @classmethod
    def mark_video_failed(cls, video_id, error_message: str) -> None:
        excluded = [
            VideoStatus.UPLOADED.value,
            VideoStatus.UPLOADING.value,
            VideoStatus.UPLOAD_UNCERTAIN.value,
        ]
        query = (
            "UPDATE video_info "
            "SET status = %s, last_error = %s, updated_at = CURRENT_TIMESTAMP "
            "WHERE id = %s AND status <> ALL(%s);"
        )
        cursor = None
        conn = None
        try:
            cursor, conn = cls.conn_db()
            cursor.execute(
                query,
                (VideoStatus.FAILED.value, error_message, video_id, excluded),
            )
            if cursor.rowcount == 0:
                current_status = cls._fetch_current_status(cursor, video_id)
                cls._safe_rollback(conn)
                if current_status is None:
                    raise RecordNotFoundError(f"No record found with video ID: {video_id}")
                raise InvalidStateTransitionError(
                    f"Cannot mark video {video_id} as failed from status '{current_status}'"
                )
            conn.commit()
            logger.info(f"Marked video {video_id} as failed: {error_message}")
        except (RecordNotFoundError, InvalidStateTransitionError, DatabaseError):
            cls._safe_rollback(conn)
            raise
        except Exception as exc:
            cls._safe_rollback(conn)
            logger.error(f"Error marking video {video_id} as failed: {exc}")
            raise DatabaseError(f"Error marking video {video_id} as failed: {exc}") from exc
        finally:
            cls.close_db(cursor, conn)

    @classmethod
    def insert_channel_info(cls, channel_info):
        cursor = None
        conn = None
        payload = (
            channel_info.__dict__
            if hasattr(channel_info, "__dict__") and not isinstance(channel_info, dict)
            else channel_info
        )
        try:
            cursor, conn = cls.conn_db()
            insert_query = """
                INSERT INTO channel_info (
                    channel_id, channel
                ) VALUES (
                    %(channel_id)s, %(channel)s
                )
                ON CONFLICT (channel_id) DO NOTHING;
            """
            cursor.execute(insert_query, payload)
            conn.commit()
        except DatabaseError:
            cls._safe_rollback(conn)
            raise
        except Exception as exc:
            cls._safe_rollback(conn)
            logger.error(f"Error inserting channel info: {exc}")
            raise DatabaseError(f"Error inserting channel info: {exc}") from exc
        finally:
            cls.close_db(cursor, conn)

    @staticmethod
    def _fetch_current_status(cursor, video_id) -> Optional[str]:
        cursor.execute("SELECT status FROM video_info WHERE id = %s;", (video_id,))
        row = cursor.fetchone()
        return row[0] if row else None

    @staticmethod
    def _safe_rollback(conn) -> None:
        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                pass

    @staticmethod
    def conn_db():
        if psycopg2 is None:
            raise DatabaseError("psycopg2 is not installed")
        conn = None
        try:
            conn = psycopg2.connect(
                dbname=os.getenv("POSTGRES_DB", "videos"),
                user=os.getenv("POSTGRES_USER", "user"),
                password=os.environ["POSTGRES_PASSWORD"],
                host=os.getenv("POSTGRES_HOST", "postgres"),
                port=int(os.getenv("POSTGRES_PORT", "5432")),
            )
            cursor = conn.cursor()
            return cursor, conn
        except Exception as exc:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
            raise DatabaseError(f"Error connecting to database: {exc}") from exc

    @staticmethod
    def close_db(cursor, conn):
        if cursor is not None:
            try:
                cursor.close()
            except Exception:
                pass
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
