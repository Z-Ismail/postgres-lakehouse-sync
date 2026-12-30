import pytest

from pgsync.checker import FANOUT, LEAF, widths
from pgsync.contract import Column, Table, differences, load

ORDERS = Table("orders", (Column("id", "bigint"), Column("total", "numeric(12,2)")))


def test_a_new_column_is_reported_but_allowed():
    breaks, new = differences(
        ORDERS, {"id": "bigint", "total": "numeric(12,2)", "gift": "boolean"}
    )
    assert breaks == [] and new == ["gift"]


def test_a_changed_type_and_a_lost_column_break_the_contract():
    assert differences(ORDERS, {"id": "bigint", "total": "numeric(14,4)"})[0] == [
        "column total is now numeric(14,4), agreed as numeric(12,2)"
    ]
    assert differences(ORDERS, {"id": "bigint"})[0] == ["column total has gone"]


def test_a_type_we_cannot_copy_is_refused_at_the_start(tmp_path):
    path = tmp_path / "contract.yml"
    path.write_text("tables: {places: {id: bigint, spot: point}}")
    with pytest.raises(KeyError):
        load(str(path))


@pytest.mark.parametrize("rows", [1, 64, 65, 20_000, 10_000_000, 3_000_000_000])
def test_blocks_always_cover_the_whole_table_and_shrink_to_a_leaf(rows):
    sizes = widths(1, rows)
    assert sizes[0] * FANOUT >= rows
    assert sizes[-1] <= LEAF
    assert all(small * FANOUT >= big for big, small in zip(sizes, sizes[1:], strict=False))
