import logging

from seaqa_indexer.workers.base_task_worker import LockingTaskWorker, run_worker
from seaqa_indexer.db import init_db_session_class
from seaqa_indexer.index.index_utils import update_connection_summary_index


logger = logging.getLogger(__name__)


class SummaryIndexTaskWorker(LockingTaskWorker):
    """Worker for processing AI summary vector indexing tasks"""

    def get_queue_name(self) -> str:
        return 'summary_index_task'

    def get_worker_name(self) -> str:
        return 'summary_index_task_worker'

    def get_lock_key(self, task_id) -> str:
        return f'summary_index_{task_id}'

    def init_dependencies(self):
        self.db_session_class = init_db_session_class()

    def process_message(self, data: dict):
        task_type = data.get('type', 'connection')
        if task_type == 'connection':
            connection_id = data.get('connection_id')
            self.work_task_handler(connection_id)
        else:
            logger.warning('summary_index_task: invalid type: %s', task_type)

    def work_task_handler(self, connection_id):
        self.execute_with_lock(
            connection_id,
            self.update_ai_index,
            connection_id
        )

    def update_ai_index(self, connection_id):
        try:
            update_connection_summary_index(connection_id, self.db_session_class)
        except Exception as e:
            logger.exception('Summary index connection: %s failed, error: %s', connection_id, e)

def main():
    run_worker(SummaryIndexTaskWorker)


if __name__ == "__main__":
    main()
