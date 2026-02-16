"""
Logging Module
--------------
This module provides asynchronous logging functionality with support for log levels,
file rotation, and custom logging policies for the TELERAGICH project.
"""

import asyncio
import enum
import sys
import os
import aiofiles
from datetime import datetime
from types import MappingProxyType
from typing import Optional, Dict, Tuple, Union

class LoggingCancellation(Exception):
    pass

class LogLevel(enum.Enum):
    SIGSTOP = -1
    DEBUG = 0
    INFO = 1
    WARNING = 2
    ERROR = 3
    FATAL = 4
    EXCEPTION = 5
    QUIET = 6
    NOTSET = 7

loglevel_dict = MappingProxyType({
    "DEBUG": LogLevel.DEBUG,
    "INFO": LogLevel.INFO,
    "WARNING": LogLevel.WARNING,
    "ERROR": LogLevel.ERROR,
    "FATAL": LogLevel.FATAL,
    "EXCEPTION": LogLevel.EXCEPTION,
    "QUIET": LogLevel.QUIET,
    "NOTSET": LogLevel.NOTSET,
})

reversed_loglevel_dict = MappingProxyType({
    LogLevel.DEBUG.value: "DEBUG",
    LogLevel.INFO.value: "INFO",
    LogLevel.WARNING.value: "WARNING",
    LogLevel.ERROR.value: "ERROR",
    LogLevel.FATAL.value: "FATAL",
    LogLevel.EXCEPTION.value: "EXCEPTION",
    LogLevel.QUIET.value: "QUIET",
    LogLevel.NOTSET.value: "NOTSET",
})

class BaseLogger:
    async def exception(self, message):
        raise NotImplementedError("Up to subclasses to implement this method.")

class FileGateway:
    """
    Class made to isolate file interactions from logger or multiple loggers.
    """
    _SIZE_DICT = {
        "b": 1, "bytes": 1, "byte": 1,
        "kb": 1024, "kilobytes": 1024, "kilobyte": 1024,
        "mb": 1024**2, "megabytes": 1024**2, "megabyte": 1024**2,
        "gb": 1024**3, "gigabytes": 1024**3, "gigabyte": 1024**3
    }
    _TIME_DICT = {
        "s": 1, "seconds": 1, "second": 1,
        "m": 60, "minutes": 60, "minute": 60,
        "h": 3600, "hours": 3600, "hour": 3600,
        "d": 86400, "days": 86400, "day": 86400
    }

    def __init__(self, file_loc: str):
        self.file_loc = file_loc
        log_dir = os.path.dirname(file_loc)
        if log_dir and not os.path.exists(log_dir):
            os.makedirs(log_dir, exist_ok=True)
        
        self._start_stamp = int(datetime.now().timestamp())
        self._message_stream: asyncio.Queue[str] = asyncio.Queue()
        self._processing_task: Optional[asyncio.Task] = None
        self._logging = True
        self._rot_type = "NONE" # Simplified from Enum for internal use if feasible, keeping existing logic
        self._rot_amt = None
        
        # Keeping RotType logic but simplifying structure if needed. 
        # For now, let's keep it compatible with existing calls.

    class RotType(enum.Enum):
        NONE = 0
        TIME = 1
        SIZE = 2
        TIME_SIZE = 3

    def start(self):
        if self._processing_task is not None:
            return
        self._processing_task = asyncio.create_task(self._stream_process())

    async def enqueue(self, message: str):
        await self._message_stream.put(message)

    def set_file_rotation(self, rot_type: RotType, amt: str):
        if self._rot_type != "NONE" and self._rot_type != self.RotType.NONE: # Handle default initialization
             # Already set
             pass

        self._rot_type = rot_type

        if rot_type == self.RotType.SIZE:
            self._rot_amt = self.convert_str_to_size(amt)
        elif rot_type == self.RotType.TIME:
            self._rot_amt = self.convert_str_to_timestamp(amt)
        elif rot_type == self.RotType.TIME_SIZE:
            time_str, size_str = amt.split("|")
            self._rot_amt = (self.convert_str_to_timestamp(time_str), self.convert_str_to_size(size_str))

    def rotate_if_needed(self, time_amt: Optional[int] = None, size_amt: Optional[int] = None):
        if self._rot_type == self.RotType.NONE or self._rot_type == "NONE":
            return False

        if self._rot_type == self.RotType.SIZE:
            if size_amt is not None and size_amt >= self._rot_amt:
                return True
        elif self._rot_type == self.RotType.TIME:
            if time_amt is not None and time_amt - self._start_stamp > self._rot_amt:
                return True
        elif self._rot_type == self.RotType.TIME_SIZE:
            if time_amt is not None and size_amt is not None:
                if time_amt - self._start_stamp > self._rot_amt[0] or size_amt >= self._rot_amt[1]:
                    return True
        return False

    async def _rotate_file(self):
        if self._processing_task:
            self._processing_task.cancel()
            try:
                await self._processing_task
            except asyncio.CancelledError:
                pass

        self._start_stamp = int(datetime.now().timestamp())
        self._processing_task = asyncio.create_task(self._stream_process())

    @classmethod
    def convert_str_to_size(cls, amt: str):
        size_amt, size_type = amt.split()
        return int(size_amt) * cls._SIZE_DICT.get(size_type.lower(), 1)

    @classmethod
    def convert_str_to_timestamp(cls, amt: str):
        time_amt, time_type = amt.split()
        return int(time_amt) * cls._TIME_DICT.get(time_type.lower(), 1)

    async def _stream_process(self):
        should_rotate = False
        actual_file_path = f"{os.path.splitext(self.file_loc)[0]}_{self._start_stamp}.log"
        
        async with aiofiles.open(actual_file_path, mode="a") as IOstream:
            # Header
            ts = int(datetime.now().timestamp())
            header = f"--- Logging Session Start ---\nTimestamp: {ts}\nProject: TELERAG\n--------------------\n"
            await IOstream.write(header)
            await IOstream.flush()
            
            while self._logging:
                try:
                    try:
                        msg = await asyncio.wait_for(self._message_stream.get(), timeout=2.0)
                    except asyncio.TimeoutError:
                        await IOstream.flush()
                        continue
                    
                    if msg is None:
                        break
                    
                    await IOstream.write(msg + "\n")
                    # Auto-flush important logs or periodically? 
                    # Original code flushed every message. Let's keep it safe.
                    await IOstream.flush() 
                    
                    try:
                        # Only check rotation every write might be expensive on IO, but ok for logs
                        file_size = os.path.getsize(actual_file_path)
                        if self.rotate_if_needed(int(datetime.now().timestamp()), file_size):
                            should_rotate = True
                            break
                    except OSError:
                        pass 

                except (asyncio.CancelledError, LoggingCancellation):
                    break
                except Exception as e:
                    print(f"[FileGateway ERROR] Failed to write: {e}", file=sys.stderr)

        if should_rotate:
            await self._rotate_file()

    async def stop(self):
        self._logging = False
        await self._message_stream.put(None) # Signal exit
        if self._processing_task:
            await self._processing_task


class LoggerComposer:
    _instance: Optional["LoggerComposer"] = None

    @classmethod
    def get_instance(cls) -> "LoggerComposer":
        if cls._instance is None:
            raise RuntimeError("LoggerComposer instance not set.")
        return cls._instance

    @classmethod
    def set_instance(cls, instance: "LoggerComposer"):
        if cls._instance is not None:
             raise RuntimeError("LoggerComposer instance already set.")
        cls._instance = instance

    def __init__(self, loglevel: str):
        self._loggers = {}
        self.level = loglevel_dict.get(loglevel, LogLevel.NOTSET)

    def __contains__(self, item):
        return item in self._loggers

    def get_logger(self, name: str) -> BaseLogger:
        if name not in self._loggers:
            raise ValueError(f"Logger {name} not found.")
        return self._loggers[name][0]

    def add_logger(self, name: str, logger: "Logger", file_location: str, gateway: "FileGateway"):
        if name in self._loggers:
            raise ValueError(f"Logger {name} already exists.")
        logger._level = self.level
        gateway.start()
        self._loggers[name] = (logger, file_location, gateway)

    def get_gateway_if_exists(self, file: str) -> Optional['FileGateway']:
        for logger in self._loggers.values():
            if logger[1] == file:
                return logger[2]
        return None

    def stop_everything(self):
        for logger in self._loggers.values():
            asyncio.create_task(logger[0].stop())
            asyncio.create_task(logger[2].stop())
        self._loggers = {}


class ComposerMeta(type):
    _instance: Optional[LoggerComposer] = None
    
    @classmethod
    def _get_composer(cls) -> LoggerComposer:
        if cls._instance is None:
            try:
                return LoggerComposer.get_instance()
            except RuntimeError:
                composer = LoggerComposer(loglevel="DEBUG")
                LoggerComposer.set_instance(composer)
                cls._instance = composer
        return cls._instance

    @classmethod
    def _stop_all_sig(cls):
        composer = cls._get_composer()
        composer.stop_everything()

    def __call__(cls, *args, **kwargs):
        composer = cls._get_composer()
        logger_name = kwargs.get("name", "default")
        logfile_location = kwargs.get("file", "log.txt")
        logfile_location = "./logs/" + logfile_location

        if logger_name in composer:
            return composer.get_logger(logger_name)

        gateway = composer.get_gateway_if_exists(logfile_location)
        if gateway is None:
            gateway = FileGateway(logfile_location)

        logger = super().__call__(*args, **kwargs)
        logger._file_gateway = gateway
        composer.add_logger(logger_name, logger, logfile_location, gateway)
        return logger


class Logger(BaseLogger, metaclass=ComposerMeta):
    def __init__(self, name: str = "default", file: str = "log.txt"):
        self.name = name
        self._level = LogLevel.NOTSET
        self._message_queue: asyncio.Queue = asyncio.Queue()
        self._queue_processing_task: Optional[asyncio.Task] = None
        self._logging = True
        self._file_gateway: Optional[FileGateway] = None
        
        # Auto-start
        self._create()

    def set_level(self, level: LogLevel):
        if self._level == LogLevel.NOTSET:
            self._level = level

    def _create(self):
        if self._queue_processing_task is not None or not self._logging:
            return
        self._queue_processing_task = asyncio.create_task(self._process_queue())
        self._logging = True

    async def log(self, loglevel: LogLevel, message: str):
        if self._level == LogLevel.QUIET:
            return
            
        if self._queue_processing_task is None:
            self._create()

        if loglevel == LogLevel.SIGSTOP:
            await self._message_queue.put(None)
            return

        # Check level
        if loglevel.value >= self._level.value:
            await self._message_queue.put((loglevel, message))

    # Shortcuts
    async def info(self, message): await self.log(LogLevel.INFO, message)
    async def debug(self, message): await self.log(LogLevel.DEBUG, message)
    async def warning(self, message): await self.log(LogLevel.WARNING, message)
    async def error(self, message): await self.log(LogLevel.ERROR, message)
    async def fatal(self, message): await self.log(LogLevel.FATAL, message)
    async def exception(self, message): await self.log(LogLevel.EXCEPTION, message)

    def _apply_decorations(self, level: LogLevel,  message: str) -> str:
        level_string = reversed_loglevel_dict.get(level.value, "UNKNOWN")
        timestamp = datetime.now().strftime("%m-%d_%H:%M:%S")
        return f"[{timestamp} - {self.name}/{level_string}] -> {message}"

    async def _process_queue(self):
        while self._logging:
            try:
                item = await self._message_queue.get()
                if item is None:
                    break
                    
                level, msg = item
                message = self._apply_decorations(level, msg)
                
                await self._print_to_console(level, message)
                
                if self._file_gateway:
                    await self._file_gateway.enqueue(message)
            except Exception as e:
                print(f"[LOGGER ERROR] {self.name}: {e}", file=sys.stderr)

    async def _print_to_console(self, level: LogLevel, message: str):
        COLORS = {
            LogLevel.DEBUG: "\033[90m",      # Grey
            LogLevel.INFO: "\033[92m",       # Green
            LogLevel.WARNING: "\033[93m",    # Yellow
            LogLevel.ERROR: "\033[91m",      # Red
            LogLevel.FATAL: "\033[95m",      # Magenta
            LogLevel.EXCEPTION: "\033[91m",  # Red
        }
        RESET = "\033[0m"
        color = COLORS.get(level, "")
        final_msg = f"{color}{message}{RESET}"
        
        # Write to stderr if error, else stdout
        out = sys.stderr if level.value >= LogLevel.ERROR.value else sys.stdout
        print(final_msg, file=out)

    async def stop(self):
        self._logging = False
        await self._message_queue.put(None)
        if self._queue_processing_task:
            await self._queue_processing_task

# Helper for global stop
def stop_logging():
    ComposerMeta._stop_all_sig()

RotType = FileGateway.RotType