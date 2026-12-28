from importlib.metadata import version, PackageNotFoundError

try:
    __version__ = version("onecdc")
except PackageNotFoundError:
    __version__ = "dev"

from .metadata_reader import FullLoadRequestError, MetadataReader, request_full_load
from .data_reader import DataReader, DataObject
from .change_reader import ChangeReader
from .name_mapper import NameMapper
from .db_writer import DBWriter
from .marts import (MartContext, MartHandler, rebuild_requested, request_rebuild,
                    request_stop, reset_stop)
from .replicator import Replicator
from .cron_runner import FullLoadCron

__all__ = ["MetadataReader", "DataReader", "DataObject", "ChangeReader", "NameMapper",
           "DBWriter", "MartContext", "MartHandler", "request_full_load", "FullLoadRequestError",
           "request_stop", "reset_stop", "request_rebuild", "rebuild_requested",
           "Replicator", "FullLoadCron", "__version__"]

