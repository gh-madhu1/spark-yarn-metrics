"""
YARN Log Parser

Reads YARN ResourceManager / NodeManager log files and extracts:
  - YarnAppInfo: application-level stats
  - ContainerEvent: individual container allocations/releases
  - GCWarning: GC anomaly entries
  - SpillWarning: shuffle spill entries
"""
from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from pathlib import Path

logger = logging.getLogger(__name__)

# ─── Regex Patterns ────────────────────────────────────────────────────────────

_TS_PATTERN = re.compile(
    r"(?P<ts>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3})"
)
_LEVEL_PATTERN = re.compile(r"\b(?P<level>INFO|WARN|ERROR|DEBUG)\b")
_COMPONENT_PATTERN = re.compile(r"\[(?P<component>[^\]]+)\]")

_APP_STATE_PATTERN = re.compile(
    r"application_state:\s*(?P<from>\w+)\s*->\s*(?P<to>\w+)\s+for\s+(?P<app_id>\S+)"
)
_CONTAINER_ALLOC_PATTERN = re.compile(
    r"Allocated container:\s*(?P<container_id>\S+)\s+on node\s+(?P<node>\S+)\s+"
    r"memory=(?P<memory_mb>\d+)MB\s+vcores=(?P<vcores>\d+)"
)
_CONTAINER_RELEASE_PATTERN = re.compile(
    r"Released container:\s*(?P<container_id>\S+)"
)
_RESOURCE_SUMMARY_PATTERN = re.compile(
    r"aggregate-resource-allocation:\s*(?P<mb_seconds>\d+)\s+MB-seconds,\s*"
    r"(?P<vcore_seconds>\d+)\s+vcore-seconds"
)
_GC_WARN_PATTERN = re.compile(
    r"Full GC detected on\s+(?P<executor_id>\S+):\s+GC time=(?P<gc_time_ms>\d+)ms"
)
_SPILL_WARN_PATTERN = re.compile(
    r"Spilling in-memory map of\s+(?P<size_mb>\d+)MB to disk"
    r".*?memoryBytesSpilled=(?P<mem_spilled_mb>\d+)MB"
)
_AM_RESTART_PATTERN = re.compile(r"AM restart.*?(?P<restart_count>\d+)")


# ─── Dataclasses ───────────────────────────────────────────────────────────────

@dataclass
class ContainerEvent:
    container_id: str
    event_type: str      # "allocated" | "released"
    timestamp: str
    node: str = ""
    memory_mb: int = 0
    vcores: int = 0


@dataclass
class GCWarning:
    timestamp: str
    executor_id: str
    gc_time_ms: int


@dataclass
class SpillWarning:
    timestamp: str
    size_mb: int
    mem_spilled_mb: int


@dataclass
class YarnAppInfo:
    app_id: str
    state_transitions: list[tuple[str, str]] = field(default_factory=list)
    containers: list[ContainerEvent] = field(default_factory=list)
    gc_warnings: list[GCWarning] = field(default_factory=list)
    spill_warnings: list[SpillWarning] = field(default_factory=list)
    am_restarts: int = 0
    total_mb_seconds: int = 0
    total_vcore_seconds: int = 0

    @property
    def num_containers_allocated(self) -> int:
        return sum(1 for c in self.containers if c.event_type == "allocated")

    @property
    def peak_memory_mb(self) -> int:
        mems = [c.memory_mb for c in self.containers if c.event_type == "allocated"]
        return max(mems) if mems else 0

    @property
    def total_gc_warnings(self) -> int:
        return len(self.gc_warnings)

    @property
    def total_spill_warnings(self) -> int:
        return len(self.spill_warnings)

    @property
    def max_gc_time_ms(self) -> int:
        return max((w.gc_time_ms for w in self.gc_warnings), default=0)


# ─── Parser ────────────────────────────────────────────────────────────────────

class YarnLogParser:
    """
    Regex-based line-by-line YARN log parser.
    Extracts container events, GC warnings, spill events, resource summaries.
    """

    def parse_file(self, path: Path) -> YarnAppInfo | None:
        """Parse a single YARN log file. Returns YarnAppInfo or None on error."""
        logger.info("Parsing YARN log: %s", path)
        # Derive app_id from filename
        app_id = path.stem  # e.g. "application_1709487200_0001"

        info = YarnAppInfo(app_id=app_id)

        try:
            with open(path, encoding="utf-8") as f:
                for line in f:
                    self._process_line(line, info)
        except OSError as exc:
            logger.error("Cannot read %s: %s", path, exc)
            return None

        logger.info(
            "  -> %s: %d containers, %d GC warns, %d spill warns",
            app_id, info.num_containers_allocated, info.total_gc_warnings, info.total_spill_warnings,
        )
        return info

    def parse_directory(self, directory: Path) -> list[YarnAppInfo]:
        """Parse all *.log files in a directory."""
        results: list[YarnAppInfo] = []
        log_files = sorted(directory.glob("*.log"))
        if not log_files:
            logger.warning("No .log files found in %s", directory)
        for f in log_files:
            info = self.parse_file(f)
            if info:
                results.append(info)
        return results

    # ─── Internal ─────────────────────────────────────────────────────────────

    def _extract_timestamp(self, line: str) -> str:
        m = _TS_PATTERN.search(line)
        return m.group("ts") if m else ""

    def _process_line(self, line: str, info: YarnAppInfo) -> None:
        ts = self._extract_timestamp(line)

        # State transitions
        m = _APP_STATE_PATTERN.search(line)
        if m:
            info.state_transitions.append((m.group("from"), m.group("to")))
            return

        # Container allocation
        m = _CONTAINER_ALLOC_PATTERN.search(line)
        if m:
            info.containers.append(ContainerEvent(
                container_id=m.group("container_id"),
                event_type="allocated",
                timestamp=ts,
                node=m.group("node"),
                memory_mb=int(m.group("memory_mb")),
                vcores=int(m.group("vcores")),
            ))
            return

        # Container release
        m = _CONTAINER_RELEASE_PATTERN.search(line)
        if m:
            info.containers.append(ContainerEvent(
                container_id=m.group("container_id"),
                event_type="released",
                timestamp=ts,
            ))
            return

        # Resource summary
        m = _RESOURCE_SUMMARY_PATTERN.search(line)
        if m:
            info.total_mb_seconds = int(m.group("mb_seconds"))
            info.total_vcore_seconds = int(m.group("vcore_seconds"))
            return

        # GC warnings
        m = _GC_WARN_PATTERN.search(line)
        if m:
            info.gc_warnings.append(GCWarning(
                timestamp=ts,
                executor_id=m.group("executor_id"),
                gc_time_ms=int(m.group("gc_time_ms")),
            ))
            return

        # Spill warnings
        m = _SPILL_WARN_PATTERN.search(line)
        if m:
            info.spill_warnings.append(SpillWarning(
                timestamp=ts,
                size_mb=int(m.group("size_mb")),
                mem_spilled_mb=int(m.group("mem_spilled_mb")),
            ))
            return

        # AM restarts
        m = _AM_RESTART_PATTERN.search(line)
        if m:
            info.am_restarts = max(info.am_restarts, int(m.group("restart_count")))
