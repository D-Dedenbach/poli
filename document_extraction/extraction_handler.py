import time
import datetime
import requests
from markitdown import MarkItDown
from document_extraction.rate_handling import rate_limit
from utils.db_connection import DBConnection
from collections import deque


class DocumentExtraction():

    def __init__(self, db_connection: DBConnection, queue_max_length: int = 100, avoid_peak_hours = True):  
        self.conn = db_connection
        self.queue_max_length = queue_max_length
        self.avoid_peak_hours = avoid_peak_hours
        self.md = None
        self.file_queue = deque([])

        
    @rate_limit(max_per_second=5)
    def extract_document(self, file_url: str, output_file: str):
        """
        Extracts and parses a document to an appropriate format
        """
        response = requests.get(url=file_url)
        response.raise_for_status()

        return response
        
        
    def queue_urls_for_download(self):
        """
        Called when the queue reaches min length to fill it up to max length again
        """
        open_slots = self.queue_max_length - len(self.file_queue)

        qry = """
            SELECT """
        return
    

    def parse_and_upload_document(self, pdf):
        """
        Parses pdf contents into markdown and inserts raw string into database
        """
        if self.md is None:
            self.md = MarkItDown(enable_plugins=False)

        result = self.md.convert_response(pdf)
        
        return result
    

    def run_extraction(self):
        """
        High level routine controlling the flow / execution loop
        """
        return