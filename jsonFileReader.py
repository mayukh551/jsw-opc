import json
import os

class JSONFileHandler:
    @staticmethod
    def read(filename, default=None):
        """Read JSON file with error handling"""
        try:
            if os.path.exists(filename):
                with open(filename, 'r', encoding='utf-8') as f:
                    return json.load(f)
            return None
        except Exception as e:
            print(f"Error reading {filename}: {e}")
            return e
    
    @staticmethod
    def write(filename, data, indent=2):
        """Write data to JSON file"""
        try:
            if not data:
                raise ValueError("Data cannot be empty")
            with open(filename, 'w', encoding='utf-8') as f:
                json.dump(data, f, indent=indent, ensure_ascii=False)
            return True
        except Exception as e:
            print(f"Error writing {filename}: {e}")
            return False