"""In-memory stand-in for just the workbook operations the publisher uses."""
from copy import deepcopy
from datetime import datetime
import re

from .history import QueueIndex
from .model import UTC
from .publication import (
    LOG_HEADERS, QUEUE, RUN_HEADERS, RUN_LOG, RUNS, STAGE_HEADERS, STAGING,
    Publisher, SheetsError,
)


class LostResponse(TimeoutError):
    """Raised after a write is committed by the receiver."""


class MemorySheets(Publisher):
    """Keep remote state alive while the demo closes and reopens SQLite."""

    def __init__(self, *, fail=False, lose_response=False):
        self.fail = fail
        self.lose_response = lose_response
        self.stage = [STAGE_HEADERS.copy()]
        self.runs = [RUN_HEADERS.copy()]
        self.log = [LOG_HEADERS.copy()]
        self.queue = []
        self.states = []
        self.row_writes = 0
        self.capacity = {5: 1000, 6: 1000}

    def now(self):
        return datetime.now(UTC)

    def metadata(self):
        return {
            name: {"sheetId": number, "gridProperties": {"rowCount": self.capacity[number]}}
            for name, number in ((STAGING, 5), (RUNS, 6))
        }

    def read_queue(self, registry):
        index = QueueIndex(registry)
        for record in self.queue:
            index.add(**record)
        return index

    def values(self, ranges):
        return [deepcopy(self._read(target)) for target in ranges]

    def _read(self, target):
        name, coordinates = target.split("!", 1)
        name = name.strip("'")
        if (name, coordinates) == (QUEUE, "R1"):
            return [["Brand new?"]]
        if (name, coordinates) == (RUN_LOG, "A:H"):
            return self.log
        if (name, coordinates) == (RUNS, "A:T"):
            return self.runs
        if (name, coordinates) == (STAGING, "A:M"):
            return [row[:13] for row in self.stage]
        match = re.fullmatch(r"A([1-9][0-9]*):(AH|T)\1", coordinates)
        if match and (name, match[2]) in {(STAGING, "AH"), (RUNS, "T")}:
            rows = self.stage if name == STAGING else self.runs
            index = int(match[1]) - 1
            return rows[index:index + 1]
        raise SheetsError(f"Unsupported fixture range {target}")

    def batch(self, requests):
        # One operation per call, exactly as in Publisher.publish().
        request, = requests
        if "appendDimension" in request:
            change = request["appendDimension"]
            self.capacity[change["sheetId"]] += change["length"]
            return

        change = request["updateCells"]
        start = change["start"]
        rows = {5: self.stage, 6: self.runs}[start["sheetId"]]
        if rows is self.stage and self.fail:
            self.fail = False
            raise SheetsError("Simulated failure before write")

        index = start["rowIndex"]
        if index < 1 or index > len(rows):
            raise SheetsError("Expected contiguous data after the header")
        values = [
            [next(iter(cell["userEnteredValue"].values())) for cell in row["values"]]
            for row in change["rows"]
        ]
        rows[index:index + len(values)] = values
        if rows is self.runs:
            self.states.extend(row[4] for row in values)
        else:
            self.row_writes += len(values)
            if self.lose_response:
                self.lose_response = False
                raise LostResponse("Staging write succeeded but its response was lost")
