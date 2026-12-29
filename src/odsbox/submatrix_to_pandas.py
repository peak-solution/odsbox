"""converts a submatrix delivered as a datamatrix protobuf object into a pandas DataFrame."""

from __future__ import annotations

from typing import TYPE_CHECKING

from odsbox.bulk_reader import BulkReader, _reject_legacy_valid_flag

if TYPE_CHECKING:
    import pandas as pd

    from .con_i import ConI


def submatrix_to_pandas(
    con_i: ConI,
    submatrix_iid: int,
    date_as_timestamp: bool = False,
    set_independent_as_index: bool = False,
    *,
    valid_flag: int | bool | None = None,
    use_flags: int | bool | None = None,
) -> pd.DataFrame:
    """
    Loads an ASAM ODS SubMatrix and returns it as a pandas DataFrame.

    Remark: Use ConI.bulk.data_read instead. Stays because of compatibility reasons.

    Args:
        con_i: ASAM ODS server session.
        submatrix_iid: ID of a submatrix to be retrieved.
        date_as_timestamp: If True, DT_DATE/DS_DATE strings are converted to pandas Timestamp.
        set_independent_as_index: Whether to set the independent column as the index.
        valid_flag: Legacy parameter. Non-None values raise TypeError; use
            ``use_flags`` for the corrected validity semantics.
        use_flags: Quality-filter bitmask. For a nonzero mask, values whose flags
            have no matching bits are replaced with a missing value (``pd.NA``,
            or ``NaN`` for floating point columns). ``True`` uses mask 15;
            ``False``, ``None``, and integer 0 disable filtering and flag loading.

    Returns:
        A pandas DataFrame containing the values of the localcolumn as pandas columns.
        The name of the localcolumn is used as pandas column name.

    Raises:
        TypeError: If ``valid_flag`` is not None.
    """

    _reject_legacy_valid_flag(valid_flag)
    return BulkReader(con_i).data_read(
        submatrix_iid=submatrix_iid,
        date_as_timestamp=date_as_timestamp,
        set_independent_as_index=set_independent_as_index,
        use_flags=use_flags,
    )
