"""
polymorphic data streaming
Ducktyping - typing.Protocol makes it so that any class with a method
named as X will be considered as inheriting it
its the opposite of nominal typing where the inheritance must
be explicit Child(Parent)
"""
import typing
from abc import abstractmethod, ABC


class DataProcessor(ABC):
    """base blueprint for all data procs"""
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
    """defining proc for numbers with its own validate and ingest methods"""
    def validate(self, data: typing.Any) -> bool:
        """checking that the data is of the correct type"""
        if isinstance(data, (int, float)):
            return True
        return (isinstance(data, list) and len(data) > 0 and
                all(isinstance(i, (int, float)) for i in data))

    def ingest(self, data: typing.Any) -> None:
        """once validated the data is appended to data buffer"""
        if not self.validate(data):
            raise ValueError("Improper numeric data")
        elements = data if isinstance(data, list) else [data]
        for item in elements:
            self.data_buffer.append((self._rank_counter, str(item)))
            self.total_processed += 1
            self._rank_counter += 1


class TextProcessor(DataProcessor):
    """defining proc for text with its own validate and ingest methods"""
    def validate(self, data: typing.Any) -> bool:
        """checking that the data is of the correct type"""
        if isinstance(data, str):
            return True
        return (isinstance(data, list) and len(data) > 0 and
                all(isinstance(i, str) for i in data))

    def ingest(self, data: typing.Any) -> None:
        """once validated the data is appended to data buffer"""
        if not self.validate(data):
            raise ValueError("Improper text data")
        elements = data if isinstance(data, list) else [data]
        for item in elements:
            self.data_buffer.append((self._rank_counter, item))
            self.total_processed += 1
            self._rank_counter += 1


class LogProcessor(DataProcessor):
    """defining proc for logs with its own validate and ingest methods"""
    def _is_valid_dict(self, d: typing.Any) -> bool:
        """validation helper to see if the data includes a log"""
        if not isinstance(d, dict):
            return False
        has_level = "log_level" in d
        has_message = "log_message" in d
        return has_level and has_message

    def validate(self, data: typing.Any) -> bool:
        """checking that the data is of the correct type"""
        if self._is_valid_dict(data):
            return True
        if isinstance(data, list) and len(data) > 0:
            return all(self._is_valid_dict(x) for x in data)
        return False

    def ingest(self, data: typing.Any) -> None:
        """once validated the data is appended to data buffer"""
        if not self.validate(data):
            raise ValueError("Improper log data")
        elements = data if isinstance(data, list) else [data]
        for item in elements:
            formatted_msg = f"{item['log_level']}: {item['log_message']}"
            self.data_buffer.append((self._rank_counter, formatted_msg))
            self.total_processed += 1
            self._rank_counter += 1


class ExportPlugin(typing.Protocol):
    """
    blueprint for all format exports
    by ducktyping any process_output defined like this will
    be admitted even if it is not explicitely declared in
    each class
    """
    def process_output(self, data: list[tuple[int, str]]) -> None:
        ...


class DataStream:
    """takes data of any type and routes, updated with output pipeline"""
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
        print("\n== DataStream statistics ==")
        if not self.processors:
            print("No processor found, no data")
            return
        for proc in self.processors:
            name = proc.__class__.__name__.replace("Processor", " Processor")
            print(f"{name}: total {proc.total_processed} items processed, "
                  f"remaining {len(proc.data_buffer)} on processor")

    def output_pipeline(self, nb: int, plugin: ExportPlugin) -> None:
        """first in first out extraction"""
        for proc in self.processors:
            extracted: list[tuple[int, str]] = []
            for _ in range(nb):
                if len(proc.data_buffer) > 0:
                    extracted.append(proc.output())
            plugin.process_output(extracted)


class CSVExportPlugin:
    """tuples into raw CSV strings"""
    def process_output(self, data: list[tuple[int, str]]) -> None:
        if not data:
            return
        print("CSV Output:")
        csv_str = ",".join(item[1] for item in data)
        print(csv_str)


class JSONExportPlugin:
    """making a json object"""
    def process_output(self, data: list[tuple[int, str]]) -> None:
        if not data:
            return
        print("JSON Output:")
        pairs = [f'"item_{item[0]}": "{item[1]}"' for item in data]
        json_str = "{" + ", ".join(pairs) + "}"
        print(json_str)


if __name__ == "__main__":
    print("=== Code Nexus - Data Stream ===\n")
    print("Initialize Data Stream...")
    stream = DataStream()
    stream.print_processors_stats()
    print("\nRegistering Processors")
    num_proc = NumericProcessor()
    text_proc = TextProcessor()
    log_proc = LogProcessor()
    stream.register_processor(num_proc)
    stream.register_processor(text_proc)
    stream.register_processor(log_proc)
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
    print(f"\nSend first batch of data on stream: {batch}")
    stream.process_stream(batch)
    stream.print_processors_stats()
    csv_plugin = CSVExportPlugin()
    print("\nSend 3 processed data from each processor to a CSV plugin:")
    stream.output_pipeline(3, csv_plugin)
    stream.print_processors_stats()
    batch_2 = [
            21,
            ['I love AI', 'LLMs are wonderful', 'Stay healthy'],
            [
                {'log_level': 'ERROR', 'log_message': '500 server crash'},
                {'log_level': 'NOTICE',
                    'log_message': 'Certificate expires in 10 days'}
            ],
            [32, 42, 64, 84, 128, 168],
            'World hello'
            ]
    print(f"\nSend another batch of data: {batch_2}")
    stream.process_stream(batch_2)
    stream.print_processors_stats()
    print("\nSend 5 processed data from each processor to a JSON plugin:")
    json_plugin = JSONExportPlugin()
    stream.output_pipeline(5, json_plugin)
    stream.print_processors_stats()
