import logging
import json

from seaqa_indexer.utils.constants import IndexStatus, SUPPORT_VECTOR_RETRIEVAL_TYPES
from seaqa_indexer.config import SEASEARCH_URL, SEASEARCH_TOKEN
from seaqa_indexer.utils.seasearch_api import SeaSearchAPI
from seaqa_indexer.utils.seaqa_db import SeaqaDB
from seaqa_indexer.handlers import get_handler
from seaqa_indexer.utils import get_since_time
from seaqa_indexer.utils.seadb_api import SeaDBAPI


logger = logging.getLogger(__name__)


def update_connection_index(connection_id, db_session_class, is_rebuild=False):
    logger.info('Start to index project connection %s', connection_id)
    seaqa_db = SeaqaDB(db_session_class)
    connection = seaqa_db.get_project_connection_by_id(connection_id)
    if not connection:
        logger.warning('Project connection %s does not exist', connection_id)
        return

    connection_is_active = connection.is_active
    if not connection_is_active:
        logger.warning('Connection %s is inactive', connection_id)
        return

    connection_type = connection.type
    connection_status = json.loads(connection.status)

    connection_status['last_index_status'] = IndexStatus.INDEXING
    seaqa_db.update_connection_status(connection_id, json.dumps(connection_status))

    old_indexed_at = connection.indexed_at
    since = get_since_time(old_indexed_at, is_rebuild)

    seasearch_api = SeaSearchAPI(SEASEARCH_URL, SEASEARCH_TOKEN)
    try:
        conn_handler = get_handler(connection_type)
        if not conn_handler:
            logger.warning('Unsupported connection type: %s for connection %s', connection_type, connection_id)
            return
        conn_handler.update_index(connection, seasearch_api, seaqa_db, since)
    except Exception as e:
        logger.exception('Connection %s update index failed, error: %s', connection_id, e)
        connection_status['last_index_status'] = IndexStatus.FAILED
        seaqa_db.update_connection_status(connection_id, json.dumps(connection_status))

    logger.info('Finish index project connection %s, connection_type is %s', connection_id, connection_type)

def update_connection_content_vector_index(connection_id, db_session_class, is_rebuild=False):
    seadb_api = SeaDBAPI()
    seaqa_db = SeaqaDB(db_session_class)
    connection = seaqa_db.get_project_connection_by_id(connection_id)

    if not connection:
        logger.warning('Connection %s does not exist', connection_id)
        return

    connection_is_active = connection.is_active
    if not connection_is_active:
        logger.warning('Connection %s is inactive', connection_id)
        return

    connection_type = connection.type
    content_vector_status = connection.content_vector_status

    if not content_vector_status:
        content_vector_status = {
            'last_content_vector_index_status': IndexStatus.PENDING,
            'last_content_vector_indexed_count': 0,
        }
    else:
        content_vector_status = json.loads(content_vector_status)

    content_vector_status['last_content_vector_index_status'] = IndexStatus.INDEXING
    seaqa_db.update_content_vector_status_and_time(connection_id, json.dumps(content_vector_status))

    project_uuid = connection.project_uuid
    last_content_vector_indexed_at = connection.content_vector_indexed_at
    since = get_since_time(last_content_vector_indexed_at, is_rebuild)

    try:
        if connection_type not in SUPPORT_VECTOR_RETRIEVAL_TYPES:
            logger.warning('Unsupported connection type: %s for connection %s', connection_type, connection_id)
            return

        handler = get_handler(connection_type)
        if not handler:
            logger.warning('Unsupported connection type: %s for connection %s', connection_type, connection_id)
            return

        seasearch_api = SeaSearchAPI(SEASEARCH_URL, SEASEARCH_TOKEN)
        handler.update_content_vector_index(project_uuid, connection_id, content_vector_status, seaqa_db, seadb_api, seasearch_api, since)
    except Exception as e:
        logger.exception('Connection %s update content vector index failed, error: %s', connection_id, e)
        content_vector_status['last_content_vector_index_status'] = IndexStatus.FAILED
        seaqa_db.update_content_vector_status_and_time(
            connection_id,
            json.dumps(content_vector_status)
        )


def update_connection_summary_index(connection_id, db_session_class, is_rebuild=False):
    logger.info('Start to index summary vectors for connection %s', connection_id)

    seadb_api = SeaDBAPI()
    seaqa_db = SeaqaDB(db_session_class)
    connection = seaqa_db.get_project_connection_by_id(connection_id)

    if not connection:
        logger.warning('Connection %s does not exist', connection_id)
        return

    connection_is_active = connection.is_active
    if not connection_is_active:
        logger.warning('Connection %s is inactive', connection_id)
        return

    connection_type = connection.type
    ai_status = connection.ai_status

    if not ai_status:
        ai_status = {
            'last_ai_index_status': IndexStatus.PENDING,
            'last_ai_indexed_count': 0,
        }
    else:
        ai_status = json.loads(ai_status)

    # Set status to processing
    ai_status['last_ai_index_status'] = IndexStatus.INDEXING
    seaqa_db.update_ai_status_and_time(connection_id, json.dumps(ai_status))

    project_uuid = connection.project_uuid
    last_ai_indexed_at = connection.ai_indexed_at

    since = get_since_time(last_ai_indexed_at, is_rebuild)

    try:
        handler = get_handler(connection_type)
        if not handler:
            logger.warning('Unsupported connection type: %s for connection %s', connection_type, connection_id)
            return
        seasearch_api = SeaSearchAPI(SEASEARCH_URL, SEASEARCH_TOKEN)
        handler.update_summary_index(project_uuid, connection_id, seadb_api, ai_status, seaqa_db, seasearch_api, since)
    except Exception as e:
        logger.exception('Connection %s update AI index failed, error: %s', connection_id, e)
        ai_status['last_ai_index_status'] = IndexStatus.FAILED
        seaqa_db.update_ai_status_and_time(connection_id, json.dumps(ai_status))
