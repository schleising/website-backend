from typing import Any

from pymongo import MongoClient
from pymongo.collection import Collection
from pymongo.database import Database


class BackendDatabase:
    def __init__(self) -> None:
        """Creates a Database instance, creates a connection to the Mongo DB
        """
        with open('src/database/db_server.txt', encoding='utf8') as serverFile:
            serverName = serverFile.read().strip()

            self.client = MongoClient(serverName, 27017)

            self.current_db: Database[dict[str, Any]] | None = None

    def set_database(self, db_name: str) -> Database[dict[str, Any]] | None:
        """Set the database within the Mongo instance

        Args:
            db_name (str): The name of the database to use

        Returns:
            The database in use
        """
        self.current_db = self.client[db_name]

        return self.current_db

    def get_database(self, db_name: str) -> Database[dict[str, Any]]:
        """Return a database handle without changing ``current_db``."""
        return self.client[db_name]

    def get_collection(
        self, collection_name: str, db_name: str | None = None
    ) -> Collection[dict[str, Any]] | None:
        """Gets a collection object given the name of the collection and, optionally, the name of the database

        Args:
            collection_name (str): The name of the collection
            db_name (str | None, optional): Optional database name. Defaults to None.
                When provided, ``current_db`` is left unchanged.

        Returns:
            The collection or None if it does not exist
        """
        if db_name is not None:
            return self.client[db_name][collection_name]
        if self.current_db is not None:
            return self.current_db[collection_name]
        return None
