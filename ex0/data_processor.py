"""
using abstract classes ABC so that separate classes
with a common interface can operate through the same workflow
 *rank is a permanent index
"""

from abc import ABC, abstractmethod
from typing import Any, Union, Dict, List, Tuple


class DataProcessor(ABC):
    """
    ABC Abstract Base Class, cant be used to create instances
    its just a blueprint
    """
    def __init__(self) -> None:
        """storing processed strings into a list and a counter"""
        self._data_storage: List[str] = []
        self._total_processed: int = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        """
        abstractmethod makes it so that any inheriting class from this must
        write its own version of this method
        """
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        """Processing data and storage"""
        pass

    def output(self) -> Tuple[int, str]:
        """extracting oldest piece of data and its rank"""
        if not self._data_storage:
            raise IndexError("No data available to output")
        item = self._data_storage.pop(0)
        result = (self._total_processed - len(self._data_storage) - 1, item)
        return result


class NumericProcessor(DataProcessor):
    """
    defining methods for numeric data
    first data must be validated
    then ingested, stored in strings
    """
    def validate(self, data: Any) -> bool:
        """
        isinstance is a builtin func that checks type and returns a bool
        in this case data can be or int or float
        or if its a list we check the type of every item within
        """
        if isinstance(data, (int, float)):
            return True
        if isinstance(data, list) and all(isinstance(x, (int, float))
                                          for x in data):
            return True
        return False

    def ingest(self, data: Union[int, float, list[Union[int, float]]]) -> None:
        """checking if data is  validated, then stored if a list or item """
        if not self.validate(data):
            raise ValueError("Improper numeric data")
        if isinstance(data, list):
            for x in data:
                self._data_storage.append(str(x))
                self._total_processed += 1
        else:
            self._data_storage.append(str(data))
            self._total_processed += 1


class TextProcessor(DataProcessor):
    """doing the same as above but for text data or lists of texts"""
    def validate(self, data: Any) -> bool:
        """checking type"""
        if isinstance(data, str):
            return True
        if isinstance(data, list) and all(isinstance(x, str) for x in data):
            return True
        return False

    def ingest(self, data: Union[str, List[str]]) -> None:
        """processing storing data"""
        if not self.validate(data):
            raise ValueError("Improper text data")
        if isinstance(data, list):
            for x in data:
                self._data_storage.append(x)
                self._total_processed += 1
        else:
            self._data_storage.append(data)
            self._total_processed += 1


class LogProcessor(DataProcessor):
    """this must override base methods to check for valid dicts"""
    def validate(self, data: Any) -> bool:
        """
        checking if single dict or a list of dict
        for item in list x must be dict
        and k v must be key value strings
        items() looks at k and v at the same time
        nested list comprehension
        """
        if isinstance(data, dict):
            return all(isinstance(k, str)
                       and isinstance(v, str) for k, v in data.items())
        if isinstance(data, list):
            return all(
                        isinstance(x, dict) and
                        all(isinstance(k, str) and isinstance(v, str)
                            for k, v in x.items()) for x in data)
        return False

    def ingest(self, data: Union[Dict[str, str],
                                 List[Dict[str, str]]]) -> None:
        """again processing validated data"""
        if not self.validate(data):
            raise ValueError("Improper log data")

        def format_log(d: Dict[str, str]) -> str:
            """combining dict values into a key:value string"""
            return ": ".join(d.values())

        if isinstance(data, list):
            for item in data:
                self._data_storage.append(format_log(item))
                self._total_processed += 1
        else:
            self._data_storage.append(format_log(data))
            self._total_processed += 1


if __name__ == "__main__":
    print("=== Code Nexus  - Data Processor ===")

    n_proc = NumericProcessor()
    print("\nTesting Numeric Processor...")
    print(f"Trying to validate input '42': {n_proc.validate(42)}")
    print(f"Trying to validate input 'Hello': {n_proc.validate('Hello')}")
    try:
        print("Test invalid ingestion of string 'foo'"
              " without prior validation:")
        n_proc.ingest("foo")  # type: ignore
    except ValueError as e:
        print(f"Got exception: {e}")
    print("Processing data: [1, 2, 3, 4, 5]")
    n_proc.ingest([1, 2, 3, 4, 5])
    print("Extracting 3 values...")
    for i in range(0, 3):
        rank, val = n_proc.output()
        print(f"Numeric value {rank}: {val}")

    t_proc = TextProcessor()
    print("\nTesting Text Processor...")
    print(f"Trying to validate input '42': {t_proc.validate(42)}")
    print("Processing data: ['Hello', 'Nexus', 'World']")
    t_proc.ingest(['Hello', 'Nexus', 'World'])
    print("Extracting 1 value...")
    rank, val = t_proc.output()
    print(f"Text value {rank}: {val}")

    l_proc = LogProcessor()
    print("\nTesting Log Processor...")
    print(f"Trying to validate input 'Hello': {l_proc.validate('Hello')}")
    log_data = [
            {'log_level': 'NOTICE', 'log_message': 'Connection to server'},
            {'log_level': 'ERROR', 'log_message': 'Unathorized access!!!'}
            ]
    l_proc.ingest(log_data)
    print(f"Processing data: {log_data}")
    print("Extracting 2 values...")
    for _ in range(2):
        rank, val = l_proc.output()
        print(f"Log entry {rank}: {val}")
