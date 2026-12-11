import logging
import datetime
import json

from seaqa_indexer.utils.seaqa_ai_api import SeaQAAIAPI
from seaqa_indexer.utils.constants import AIStatus
from seaqa_indexer.handlers import get_handler


logger = logging.getLogger(__name__)

def generate_summaries_and_vectors(seadb_api, seaqa_db, mq, connection_id):
    logger.info('start generate summaries and vectors, connection: %s', connection_id)
    project_connection = seaqa_db.get_project_connection_by_id(connection_id)
    if not project_connection:
        logger.warning('connection: %s not found', connection_id)
        return

    connection_is_active = project_connection.is_active
    if not connection_is_active:
        logger.warning('connection: %s is inactive', connection_id)
        return

    project_uuid = project_connection.project_uuid
    connection_type = project_connection.type
    ai_status = project_connection.ai_status
    if not ai_status:
        ai_status = {
            'last_ai_processing_status': AIStatus.PENDING,
            'last_ai_processing_count': 0,
        }
    else:
        ai_status = json.loads(ai_status)

    ai_status['last_ai_processing_status'] = AIStatus.PROCESSING
    seaqa_db.update_ai_status_and_time(connection_id, json.dumps(ai_status))

    try:
        conn_handler = get_handler(connection_type)
        if not conn_handler:
            logger.warning('Unsupported connection type: %s for connection %s', connection_type, connection_id)
            return

        ai_processing_count = conn_handler.process_ai(seadb_api, connection_id, project_uuid)

        logger.info('AI processing completed for connection %s', connection_id)
        ai_status['last_ai_processing_status'] = AIStatus.COMPLETED
        ai_status['last_ai_processing_count'] = ai_processing_count
        last_ai_processing_time = datetime.datetime.now(datetime.UTC)
        seaqa_db.update_ai_status_and_time(connection_id, json.dumps(ai_status), last_ai_processing_time)
        summary_index_msg = {
            'connection_id': connection_id,
            'type': 'connection',
        }
        mq.lpush('summary_index_task', json.dumps(summary_index_msg))
    except Exception as e:
        logger.exception('Connection %s process AI generate summaries and vectors failed, error: %s', connection_id, e)
        ai_status['last_ai_processing_status'] = AIStatus.FAILED
        seaqa_db.update_ai_status_and_time(connection_id, json.dumps(ai_status))
    logger.info('Finish generate summaries and vectors, connection: %s', connection_id)
