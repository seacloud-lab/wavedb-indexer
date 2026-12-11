import argparse
import logging
import sys

from seaqa_indexer.config import SEASEARCH_TOKEN, SEASEARCH_URL
from seaqa_indexer.db import init_db_session_class
from seaqa_indexer.index.index_utils import (
    update_connection_content_vector_index,
    update_connection_index,
    update_connection_summary_index,
)
from seaqa_indexer.index.utils import (
    gen_conn_summary_index_name,
    gen_content_vector_index_name,
    gen_index_name_by_type,
    init_logging,
)
from seaqa_indexer.utils.seaqa_db import SeaqaDB
from seaqa_indexer.utils.seasearch_api import SeaSearchAPI

logger = logging.getLogger(__name__)


class IndexManager:
    def __init__(self):
        self.db_session_class = init_db_session_class()
        self.seaqa_db = SeaqaDB(self.db_session_class)
        self.seasearch_api = SeaSearchAPI(SEASEARCH_URL, SEASEARCH_TOKEN)

    def get_connection_info(self, connection_id):
        connection = self.seaqa_db.get_project_connection_by_id(connection_id)
        if not connection:
            raise ValueError(f'Connection {connection_id} does not exist')
        return connection.id, connection.type

    def update_connection_index(self, connection_id):
        update_connection_index(connection_id, self.db_session_class, is_rebuild=True)
        update_connection_summary_index(connection_id, self.db_session_class, is_rebuild=True)
        update_connection_content_vector_index(connection_id, self.db_session_class, is_rebuild=True)

    def generate_index_names(self, connection_id):
        connection_id, connection_type = self.get_connection_info(connection_id)
        return [
            gen_index_name_by_type(connection_id, connection_type),
            gen_conn_summary_index_name(connection_id, connection_type),
            gen_content_vector_index_name(connection_id, connection_type),
        ]

    def delete_connection_indices(self, connection_id):
        for index_name in self.generate_index_names(connection_id):
            self.seasearch_api.delete_index_by_name(index_name)
            logger.info('Deleted connection index: %s', index_name)


def update(connection_id):
    IndexManager().update_connection_index(connection_id)
    logger.info('Connection index rebuild completed: %s', connection_id)


def clear(connection_id):
    IndexManager().delete_connection_indices(connection_id)
    logger.info('Connection indexes cleared: %s', connection_id)


def create_parser():
    parser = argparse.ArgumentParser(description='SeaQA connection index management tool')
    subparsers = parser.add_subparsers(title='commands', dest='command', required=True)

    parser.add_argument(
        '--logfile', default=sys.stdout, type=argparse.FileType('a'),
        help='Log file path (default: stdout)',
    )
    parser.add_argument(
        '--loglevel', default='info', choices=['debug', 'info', 'warning', 'error'],
        help='Log level (default: info)',
    )
    parser.add_argument('--connection-id', required=True, help='Connection ID to operate on')

    subparsers.add_parser('update', help='Rebuild a connection index').set_defaults(func=update)
    subparsers.add_parser('clear', help='Delete a connection index').set_defaults(func=clear)
    return parser


def main():
    parser = create_parser()
    args = parser.parse_args()
    init_logging(args)
    try:
        args.func(args.connection_id)
    except Exception as e:
        logger.exception('Connection index command failed: %s', e)
        sys.exit(1)


if __name__ == '__main__':
    main()
