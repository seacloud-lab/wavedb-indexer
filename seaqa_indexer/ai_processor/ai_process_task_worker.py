import logging

from seaqa_indexer.workers.base_task_worker import LockingTaskWorker, run_worker
from seaqa_indexer.utils.seadb_api import SeaDBAPI
from seaqa_indexer.ai_processor.ai_processor import generate_summaries_and_vectors
from seaqa_indexer.db import init_db_session_class
from seaqa_indexer.utils.seaqa_db import SeaqaDB


logger = logging.getLogger(__name__)


class AIProcessTaskWorker(LockingTaskWorker):
    def get_queue_name(self) -> str:
        return 'ai_process_task'

    def get_worker_name(self) -> str:
        return 'ai_process_task_worker'

    def get_lock_key(self, task_id) -> str:
        return f'ai_process_{task_id}'

    def init_dependencies(self):
        self.seadb_api = SeaDBAPI()
        self.db_session_class = init_db_session_class()
        self.seaqa_db = SeaqaDB(self.db_session_class)

    def process_message(self, data: dict):
        task_type = data.get('type', 'connection')
        if task_type != 'connection':
            logger.warning('ai_process_task: invalid type: %s', task_type)
            return
        connection_id = data.get('connection_id')
        self.work_task_handler(connection_id)

    def work_task_handler(self, connection_id):
        self.execute_with_lock(
            connection_id,
            self.process_ai_summary,
            connection_id
        )

    def process_ai_summary(self, connection_id):
        try:
            generate_summaries_and_vectors(self.seadb_api, self.seaqa_db, self.mq, connection_id)
        except Exception as e:
            logger.exception('AI process connection: %s failed, error: %s', connection_id, e)

def main():
    run_worker(AIProcessTaskWorker)


if __name__ == "__main__":
    main()
