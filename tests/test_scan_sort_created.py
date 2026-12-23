"""筛选结果排序：入库早的在上；入库时间随结果返回。"""
from types import SimpleNamespace

from core.db import MediaItem
from services import scanner


def _it(i, d, size=1):
    return SimpleNamespace(id=i, date_created=d, size=size)


def test_items_sorted_earliest_first_empty_last():
    items = [_it(1, "2024-03-01T00:00:00Z"), _it(2, ""), _it(3, "2023-01-01T00:00:00Z")]
    scanner._sort_items_by_created_asc(items)
    assert [x.id for x in items] == [3, 1, 2]


def test_groups_sorted_by_earliest_created_empty_last():
    g1 = {"title": "B", "items": [_it(1, "2024-05-01T00:00:00Z")]}
    g2 = {"title": "A", "items": [_it(2, "2023-02-01T00:00:00Z"), _it(3, "2025-01-01T00:00:00Z")]}
    g3 = {"title": "C", "items": [_it(4, "")]}
    groups = [g1, g2, g3]
    scanner._sort_grouped_by_created_asc(groups)
    assert [g["title"] for g in groups] == ["A", "B", "C"]


def test_serialize_findings_includes_date_created():
    from app import serialize_findings

    m = MediaItem(emby_id="e1", name="n", path="/a/b.mp4",
                  date_created="2024-01-01T00:00:00.0000000Z")
    out = serialize_findings([{"title": "t", "items": [m]}])
    assert out[0]["items"][0]["date_created"] == "2024-01-01T00:00:00.0000000Z"
