"""
unifying all previous processors into a single 'adaptive' one
so we can add later new procs using the same class
"""

import typing
from abc import ABC, abstractmethod


class DataProcessor(ABC):
    """base model class for all processors"""
    def __init__(self) -> None:
        """tracking processed items, queued items and 'rank' unique ID"""
        self.total_processed: int = 0
        self.data_buffer: list[tuple[int, str]] = []
        self._rank_counter: int = 0

    @abstractmethod
    def validate(self, data: typing.Any) -> bool:
        """must be overriden by a specific method"""
        pass

    @abstractmethod
    def ingest(self, data: typing.Any) -> None:
        """must be overriden by a specific class method"""
        pass

    def output(self) -> typing.Tuple[int, str]:
        """extracts oldest item and rank"""
        if not self.data_buffer:
            raise IndexError("No data available to output")
        return self.data_buffer.pop(0)


class NumericProcessor(DataProcessor):
    """class inheriting from parent but specifying its own methods"""
    def validate(self, data: typing.Any) -> bool:
        """checking data types appropriate for a numeric proc"""
        if isinstance(data, (int, float)):
            return True
        return (isinstance(data, list) and len(data) > 0 and
                all(isinstance(i, (int, float)) for i in data))

    def ingest(self, data: typing.Any) -> None:
        """once data is validated it here it gets added to the data_buffer"""
        if not self.validate(data):
            raise ValueError("Improper numeric data")
        elements = data if isinstance(data, list) else [data]
        for item in elements:
            self.data_buffer.append((self._rank_counter, str(item)))
            self.total_processed += 1
            self._rank_counter += 1


class TextProcessor(DataProcessor):
    """child class inheriting from base parent with its own methods"""
    def validate(self, data: typing.Any) -> bool:
        """checking data types"""
        if isinstance(data, str):
            return True
        return (isinstance(data, list) and len(data) > 0 and
                all(isinstance(i, str) for i in data))

    def ingest(self, data: typing.Any) -> None:
        """adds data to data buffer after validation"""
        if not self.validate(data):
            raise ValueError("Improper text data")
        elements = data if isinstance(data, list) else [data]
        for item in elements:
            self.data_buffer.append((self._rank_counter, item))
            self.total_processed += 1
            self._rank_counter += 1


class LogProcessor(DataProcessor):
    """child class inheriting from base parent with its own methods"""
    def _is_valid_dict(self, d: typing.Any) -> bool:
        """checking if data is a dict"""
        if not isinstance(d, dict):
            return False
        has_level = "log_level" in d
        has_message = "log_message" in d
        return (has_level and has_message and
                isinstance(d["log_level"], str) and
                isinstance(d["log_message"], str))

    def validate(self, data: typing.Any) -> bool:
        """checks data type of logs via helper _is_valid_dict function"""
        if self._is_valid_dict(data):
            return True
        if isinstance(data, list) and len(data) > 0:
            return all(self._is_valid_dict(x) for x in data)
        return False

    def ingest(self, data: typing.Any) -> None:
        """implements its own way to ingest this type of data"""
        if not self.validate(data):
            raise ValueError("Improper log data")
        elements = data if isinstance(data, list) else [data]
        for item in elements:
            formatted_msg = f"{item['log_level']}: {item['log_message']}"
            self.data_buffer.append((self._rank_counter, formatted_msg))
            self.total_processed += 1
            self._rank_counter += 1


class DataStream:
    """takes data of any type and routes"""
    def __init__(self) -> None:
        """list to store registered processor objects"""
        self.processors: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        """adds a processor to the processor list"""
        self.processors.append(proc)

    def process_stream(self, stream: list[typing.Any]) -> None:
        """for every piece of data it tries every processor"""
        for element in stream:
            handled = False
            for proc in self.processors:
                if proc.validate(element):
                    proc.ingest(element)
                    handled = True
                    break
            if not handled:
                print(f"DataStream error - Can't process element in"
                      f" stream: {element}")

    def print_processors_stats(self) -> None:
        """data from all procs"""
        print("== DataStream statistics ==")
        if not self.processors:
            print("No processor found, no data")
            return
        for proc in self.processors:
            name = proc.__class__.__name__.replace("Processor", " Processor")
            print(f"{name}: total {proc.total_processed} items processed, "
                  f"remaining {len(proc.data_buffer)} on processor")


if __name__ == "__main__":
    print("=== Code Nexus - Data Stream ===\n")
    print("Initialize Data Stream...")
    stream = DataStream()
    stream.print_processors_stats()
    print("\nRegistering Numeric Processor\n")
    num_proc = NumericProcessor()
    stream.register_processor(num_proc)
    batch = [
        'Hello world',
        [3.14, -1, 2.71],
        [
            {'log_level': 'WARNING', 'log_message':
                'Telnet access! Use ssh instead'},
            {'log_level': 'INFO', 'log_message': 'User wil is connected'}
        ],
        42,
        ['Hi', 'five']
            ]
    print(f"Send first batch of data on stream: {batch}")
    stream.process_stream(batch)
    stream.print_processors_stats()
    print("\nRegistering other data processors")
    text_proc = TextProcessor()
    log_proc = LogProcessor()
    stream.register_processor(text_proc)
    stream.register_processor(log_proc)
    print("Send the same batch again")
    stream.process_stream(batch)
    stream.print_processors_stats()
    print("\nConsume some elements from the data processors: "
          "Numeric 3, Text 2, Log 1")
    for _ in range(3):
        num_proc.output()
    for _ in range(2):
        text_proc.output()
    for _ in range(1):
        log_proc.output()
    stream.print_processors_stats()
