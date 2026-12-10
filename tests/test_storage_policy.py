from tools.ml_support import (
    MAX_PROJECT_BYTES,
    MIN_AVAILABLE_RAM_BYTES,
    MIN_FREE_BYTES,
    RESEARCH_SCRATCH_BYTES,
    can_download,
    can_start_research,
)


def test_research_preserves_disk_and_ram_floors_after_scratch():
    required = MIN_FREE_BYTES + RESEARCH_SCRATCH_BYTES
    assert not can_start_research(".", required - 1, MIN_AVAILABLE_RAM_BYTES, 1)
    assert not can_start_research(".", required, MIN_AVAILABLE_RAM_BYTES - 1, 1)
    assert can_start_research(".", required, MIN_AVAILABLE_RAM_BYTES, 1)
    assert not can_start_research(
        ".", required, MIN_AVAILABLE_RAM_BYTES, MAX_PROJECT_BYTES - RESEARCH_SCRATCH_BYTES + 1
    )


def test_download_preserves_50_gib_floor_and_project_cap():
    assert not can_download(".", 1_000, MIN_FREE_BYTES + 999)
    assert can_download(".", 1_000, MIN_FREE_BYTES + 1_000, MAX_PROJECT_BYTES - 1_000)
    assert not can_download(".", -1, MIN_FREE_BYTES * 2)
    assert not can_download(".", 1_001, MIN_FREE_BYTES + 10_000, MAX_PROJECT_BYTES - 1_000)
