import duckdb
import pandas as pd
from threading import Lock
from typing import Optional


class DBConnection:
    """
    Thread-safe singleton DB connection manager.

    Ensures that only one DuckDB connection exists per database.
    Thread Safety:
        - Singleton creation is protected by a class-level lock
        - Query execution is protected by an instance-level lock
        - Safe for multi-threaded use

    Usage:
        db = DBConnection("/path/to/database.duckdb")
        df = db.query("SELECT * FROM documents")
        db.execute("INSERT INTO documents VALUES (?, ?)", (1, "test"))
    """
    _instances = {}
    _class_lock = Lock()

    # Apply lock at initialization of class instance to ensure only one active instance: Singleton
    def __new__(cls, db_path: str) -> 'DBConnection':

        # Only one instance can enter this lock
        with cls._class_lock:
            if db_path not in cls._instances:
                instance = super().__new__(cls) 

                instance._db_path = db_path
                instance._connection = None
                instance._query_lock = Lock()

                cls._instances[db_path] = instance 
        return cls._instances[db_path]
    
    def connect(self):
        if self._connection is None:
            self._connection = duckdb.connect(self._db_path)
    
    def execute(self, query: str, params: tuple = None) -> bool:
        """
        Execute INSERT, UPDATE, or DELETE queries. 
        Does not auto-commit or auto-rollback unless used within context manager.

        Args:
            query: SQL query string
            params: Tuple of parameters for parameterized queries

        Returns:
            True on success, False on failure

        Raises:
            ConnectionError: If query execution fails
        """
        if self._connection is None:
            self.connect()

        with self._query_lock:
            try:
                self._connection.execute(query, params or ())
                return True
            
            except duckdb.Error as e:
                raise SyntaxError(f"Execute failed: {e}") from e

    def query(self, query: str, params: tuple = None) -> pd.DataFrame:
        """
        Execute a SELECT query and return results as a DataFrame.
        Does not auto-commit or auto-rollback unless used within context manager.

        Args:
            query: SQL query string
            params: Tuple of parameters for parameterized queries

        Returns:
            pandas.DataFrame with query results

        Raises:
            ConnectionError: If query execution fails
        """

        if self._connection is None:
            self.connect()

        with self._query_lock:
            try:
                result = self._connection.execute(query, params or ())
                # Convert to DataFrame
                columns = [desc[0] for desc in result.description]
                data = result.fetchall()

                return pd.DataFrame(data, columns=columns)
            except duckdb.Error as e:
                raise ConnectionError(f"Query failed: {e}") from e


    def __enter__(self):
        with self._query_lock:
            self.connect()
            self._connection.execute("BEGIN")
        return self
    

    def __exit__(self, exc_type, exc_val, exc_tb):
        with self._query_lock:
            if exc_type is None:
                self._connection.execute("COMMIT")
            else:
                self._connection.execute("ROLLBACK")

            
    def close(self):
        with self._query_lock:
            if self._connection:
                self._connection.close()
                self._connection = None