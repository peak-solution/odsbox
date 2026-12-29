"""utility to help loading local column values"""

from __future__ import annotations

import logging
from enum import IntEnum
from typing import TYPE_CHECKING, Any

import numpy as np
import pandas as pd

from odsbox.datamatrices_to_pandas import ensure_nullable_dtype, extract_column_unit_ids, to_pandas
from odsbox.proto.ods_pb2 import (
    DataMatrices,
    ValueMatrixRequestStruct,
)  # pylint: disable=E0611

if TYPE_CHECKING:
    from .con_i import ConI


def _reject_legacy_valid_flag(valid_flag: int | bool | None) -> None:
    if valid_flag is not None:
        raise TypeError(
            "valid_flag is no longer supported because its validity semantics were inverted; "
            "use use_flags for the corrected behavior."
        )


class SeqRepEnum(IntEnum):
    """
    Enumeration for local column sequence representation types.
    They are defined in ASAM ODS base model and transported as integers.
    In the ASAM ODS standard they are defined lower case.
    """

    # pylint: disable=C0103
    explicit = 0
    implicit_constant = 1
    implicit_linear = 2
    implicit_saw = 3
    raw_linear = 4
    raw_polynomial = 5
    formula = 6  # deprecated
    external_component = 7
    raw_linear_external = 8
    raw_polynomial_external = 9
    raw_linear_calibrated = 10
    raw_linear_calibrated_external = 11
    raw_rational = 12
    raw_rational_external = 13
    # pylint: enable=C0103


class BulkReader:
    """
    BulkReader is a class for reading data in bulk from a ConI instance.
    It contains some convenient methods for querying and retrieving bulk data.

    Example::

        from odsbox.con_i import ConI

        with ConI(
            url="https://MYSERVER/api",
            auth=("USER", "PASSWORD"),
        ) as con_i:
            submatrix_id = 1234
            df = con_i.bulk.data_read(submatrix_id, ["Time", "Co*"])

    Remark: If the provided methods do not work for a client the source code can be used
    to create customer specific code to retrieve bulk data.

    Remark: ``query()`` can load raw flags, while ``data_read()`` and ``valuematrix_read()``
    can filter values using ``use_flags``. Values whose flags have no bits in common with a
    nonzero mask are replaced by a missing value rather than being dropped.
    """

    _log: logging.Logger = logging.getLogger(__name__)

    def __init__(self, con_i: ConI) -> None:
        """Initialize the BulkReader with a ConI instance."""
        self.__con_i = con_i
        self._unit_name_lookup_cache: dict[int, str] | None = None

    def unit_name_lookup(self, update: bool = False) -> dict[int, str]:
        """
        Get a mapping of unit id to unit name. This is used to cache the unit names for better readability of the data.

        Args:
            update: If True, force update the cache.

        Returns:
            A dictionary mapping unit id to unit name.
        """
        if self._unit_name_lookup_cache is None or update:
            try:
                units_df = self.__con_i.query({"AoUnit": {}, "$attributes": {"id": 1, "name": 1}})
                self._unit_name_lookup_cache = dict(zip(units_df["id"], units_df["name"]))
            except Exception as e:
                self._unit_name_lookup_cache = {}
                self._log.warning(f"Failed to load unit names: {e}")
        return self._unit_name_lookup_cache

    @staticmethod
    def __apply_sequence_representation(
        localcolumn_df: pd.DataFrame,
        values_start: int = 0,
        values_limit: int = 0,
        calculate_raw: bool = True,
    ) -> None:
        """
        Apply sequence representation to the values in the DataFrame.
        This function modifies the 'values' column in place based on the sequence representation type.
        The dataframe is expected to have the following columns:
        - name: the name of the local column
        - values: the values of the local column
        - sequence_representation: the sequence representation type
        - generation_parameters: the generation parameters if raw types are used in sequence_representation
        - number_of_rows: maximal row count for the local column

        Args:
            localcolumn_df: DataFrame containing local column metadata and bulk data.
                The dataframe is changed inplace.
            values_start: Zero based starting index for the values to be processed.
            values_limit: Maximum number of values to be processed.
            calculate_raw: Whether to calculate raw values for certain sequence representations.
        """
        names = localcolumn_df["name"].tolist()
        values_list = localcolumn_df["values"].tolist()
        seq_reps = (
            localcolumn_df["sequence_representation"].fillna(SeqRepEnum.explicit.value).tolist()
            if "sequence_representation" in localcolumn_df.columns
            else [SeqRepEnum.explicit.value] * len(names)
        )
        num_rows = (
            localcolumn_df["number_of_rows"].fillna(0).tolist()
            if "number_of_rows" in localcolumn_df.columns
            else [0] * len(names)
        )
        gen_params = localcolumn_df.get("generation_parameters", None)
        gen_params_list = gen_params.tolist() if gen_params is not None else [None] * len(names)

        new_values = []

        for index, (name, vals, sequence_representation, number_of_rows, generation_parameters) in enumerate(
            zip(names, values_list, seq_reps, num_rows, gen_params_list)
        ):
            sequence_representation = int(sequence_representation)
            number_of_rows = int(number_of_rows)

            if name is None:
                raise ValueError(f"Missing 'name' field for row at index {index}.")
            if vals is None:
                raise ValueError(f"Missing 'values' field for column '{name}' at index {index}.")

            if values_start > number_of_rows:
                raise ValueError(
                    f"values_start {values_start} is greater than number_of_rows {number_of_rows} for column '{name}'."
                )
            values_count = (
                min(number_of_rows - values_start, values_limit) if values_limit > 0 else number_of_rows - values_start
            )

            if sequence_representation in [
                SeqRepEnum.explicit,
                SeqRepEnum.external_component,
            ]:
                new_values.append(vals)
            elif sequence_representation == SeqRepEnum.implicit_constant:
                if len(vals) >= 1:
                    new_values.append([vals[0]] * values_count)
                else:
                    raise ValueError(f"Generation parameters missing for implicit_constant in column '{name}'.")
            elif sequence_representation == SeqRepEnum.implicit_linear:
                if len(vals) >= 2:
                    new_values.append(
                        [vals[0] + x * vals[1] for x in range(0 + values_start, values_count + values_start)]
                    )
                else:
                    raise ValueError(f"Generation parameters missing for implicit_linear in column '{name}'.")
            elif sequence_representation in [
                SeqRepEnum.raw_linear,
                SeqRepEnum.raw_linear_external,
            ]:
                if calculate_raw:
                    if isinstance(generation_parameters, list | tuple) and len(generation_parameters) >= 2:
                        p1 = generation_parameters[0]
                        p2 = generation_parameters[1]
                        double_vals = np.array(vals, dtype=float)
                        new_values.append((p1 + p2 * double_vals).tolist())
                    else:
                        raise ValueError(f"Generation parameters missing for raw_linear in column '{name}'.")
                else:
                    new_values.append(vals)
            elif sequence_representation in [
                SeqRepEnum.raw_linear_calibrated,
                SeqRepEnum.raw_linear_calibrated_external,
            ]:
                if calculate_raw:
                    if isinstance(generation_parameters, list | tuple) and len(generation_parameters) >= 3:
                        p1 = generation_parameters[0]
                        p2 = generation_parameters[1]
                        p3 = generation_parameters[2]
                        double_vals = np.array(vals, dtype=float)
                        new_values.append(((p1 + p2 * double_vals) * p3).tolist())
                    else:
                        raise ValueError(f"Generation parameters missing for raw_linear_calibrated in column '{name}'.")
                else:
                    new_values.append(vals)
            elif sequence_representation in [
                SeqRepEnum.raw_rational,
                SeqRepEnum.raw_rational_external,
            ]:
                if calculate_raw:
                    if isinstance(generation_parameters, list | tuple) and len(generation_parameters) >= 6:
                        p1 = generation_parameters[0]
                        p2 = generation_parameters[1]
                        p3 = generation_parameters[2]
                        p4 = generation_parameters[3]
                        p5 = generation_parameters[4]
                        p6 = generation_parameters[5]
                        double_vals = np.array(vals, dtype=float)
                        numerator = p1 * double_vals**2 + p2 * double_vals + p3
                        denominator = p4 * double_vals**2 + p5 * double_vals + p6
                        new_values.append((numerator / denominator).tolist())
                    else:
                        raise ValueError(f"Generation parameters missing for raw_rational in column '{name}'.")
                else:
                    new_values.append(vals)
            else:
                raise ValueError(
                    f"Unhandled sequence representation {SeqRepEnum(sequence_representation).name} for column '{name}'."
                )

        localcolumn_df["values"] = new_values

    def query(
        self,
        localcolumn_jaquel_condition: dict[str, Any],
        date_as_timestamp: bool = True,
        row_limit: int = 0,
        values_start: int = 0,
        values_limit: int = 0,
        calculate_raw: bool = True,
        *,
        raise_on_partial_result: bool = False,
        load_flags: bool = False,
    ) -> pd.DataFrame:
        """
        Query bulk data for local columns based on the provided Jaquel query condition.
        This method can be used to retrieve local columns bulk data based on a Jaquel query.

        Example::

            from odsbox.con_i import ConI

            with ConI(
                url="https://MYSERVER/api",
                auth=("USER", "PASSWORD"),
            ) as con_i:
                conditions = {"submatrix.measurement.name": {"$like": "Profile_5?"}}
                con_i.bulk.add_column_filters(conditions, ["Time", "Coolant"], column_patterns_case_insensitive=False)
                df = con_i.bulk.query(conditions)

        Args:
            localcolumn_jaquel_condition: Jaquel query condition for local columns.
                ``{"AoLocalColumn": localcolumn_jaquel_condition}`` is used to determine
                the local columns to load.
            date_as_timestamp: Whether to treat date columns as timestamps. This will convert
                ASAM ODS date columns to pandas datetime objects.
            row_limit: Maximum number of rows to return. Can be used to avoid huge amount of
                local columns to be returned.
            values_start: Zero-based starting index for the values to be processed. Used for chunk loading.
            values_limit: Maximum number of values to be retrieved in this chunk. 0 means all remaining values.
            calculate_raw: Whether to calculate raw values for certain raw sequence representations.
            raise_on_partial_result: If True, raise
                :class:`~odsbox.datamatrices_to_pandas.PartialResultError` when the server
                returns a partial result instead of returning a truncated DataFrame.
                Defaults to False to preserve existing behavior.
            load_flags: If True, load the flags attribute for each local column. This requires that the AoLocalColumn
                entity has an attribute derived from base name "flags".

        Returns:
            The Pandas DataFrame contains the local_column metadata and values as DataFrame columns.
            ``df.attrs["unit_names"]`` is set to a ``dict[str, str]`` mapping each local column
            name to its unit name (empty string when the unit id is unknown or zero).
            ``df.attrs["partial_result"]`` is set to the ``partial_result`` flag reported by the
            server (see :func:`~odsbox.datamatrices_to_pandas.to_pandas`).

        Raises:
            requests.HTTPError: If access fails.
            odsbox.datamatrices_to_pandas.PartialResultError: If ``raise_on_partial_result``
                is True and the server could not return all matching data in this response.
        """

        lc_meta_df: pd.DataFrame = self.__con_i.query_data(
            {
                "AoLocalColumn": localcolumn_jaquel_condition,
                "$attributes": {
                    "id": 1,
                    "name": 1,
                    "independent": 1,
                    "sequence_representation": 1,
                    "submatrix": 1,
                    "submatrix.number_of_rows": 1,
                },
                "$options": {"$rowlimit": row_limit},
            }
        )
        lc_meta_df.columns = pd.Index(
            [
                "id",
                "name",
                "independent",
                "sequence_representation",
                "submatrix",
                "number_of_rows",
            ]
        )
        lc_meta_df.set_index("id", inplace=True)

        raw_seq_rep_values = {
            SeqRepEnum.raw_linear.value,
            SeqRepEnum.raw_polynomial.value,
            SeqRepEnum.raw_linear_external.value,
            SeqRepEnum.raw_polynomial_external.value,
            SeqRepEnum.raw_linear_calibrated.value,
            SeqRepEnum.raw_linear_calibrated_external.value,
        }
        contains_raw_seq_rep = lc_meta_df["sequence_representation"].dropna().astype(int).isin(raw_seq_rep_values).any()

        attributes = {
            "id": 1,
            "values": 1,
        }
        if contains_raw_seq_rep:
            attributes["generation_parameters"] = 1

        if load_flags and self.__con_i.mc.attribute_no_throw("AoLocalColumn", "flags") is not None:
            attributes["flags"] = 1

        localcolumn_bulk_dms = self.__con_i.data_read_jaquel(
            {
                "AoLocalColumn": localcolumn_jaquel_condition,
                "$attributes": attributes,
                "$options": {
                    "$seqskip": values_start,
                    "$seqlimit": values_limit,
                    "$rowlimit": row_limit,
                },
            }
        )
        unit_names = self._extract_unit_names(localcolumn_bulk_dms)
        localcolumn_bulk_df = to_pandas(
            localcolumn_bulk_dms,
            date_as_timestamp=date_as_timestamp,
            prefer_np_array_for_unknown=True,
            raise_on_partial_result=raise_on_partial_result,
        )
        del localcolumn_bulk_dms  # free memory
        # capture partial_result flag before merge (pandas does not propagate .attrs through merge)
        partial_result = bool(localcolumn_bulk_df.attrs.get("partial_result", False))
        localcolumn_bulk_df.columns = pd.Index([attr for attr in attributes])

        # merge metadata into bulk, preserving bulk order (left join)
        merged: pd.DataFrame = localcolumn_bulk_df.merge(lc_meta_df, left_on="id", right_index=True, how="left")

        missing_meta_ids = merged[merged["name"].isna()]["id"].unique()
        if len(missing_meta_ids):
            raise KeyError(f"Missing metadata for ids: {sorted(missing_meta_ids)}.")

        BulkReader.__apply_sequence_representation(
            merged,
            values_start=values_start,
            values_limit=values_limit,
            calculate_raw=calculate_raw,
        )

        # Reorder columns to put submatrix, name, id, values as first four columns
        desired_first_cols = ["submatrix", "name", "id", "values"]
        existing_cols = merged.columns.tolist()
        remaining_cols = [col for col in existing_cols if col not in desired_first_cols]
        new_column_order = desired_first_cols + remaining_cols
        merged = merged[new_column_order]
        self._attach_unit_attr(merged, merged["name"], unit_names)
        merged.attrs["partial_result"] = partial_result

        return merged

    def data_read(
        self,
        submatrix_iid: int,
        column_patterns: list[str] | None = None,
        column_patterns_case_insensitive: bool = False,
        date_as_timestamp: bool = True,
        set_independent_as_index: bool = True,
        values_start: int = 0,
        values_limit: int = 0,
        *,
        raise_on_partial_result: bool = False,
        valid_flag: int | bool | None = None,
        use_flags: int | bool | None = None,
    ) -> pd.DataFrame:
        """
        Loads an ASAM ODS SubMatrix and returns it as a pandas DataFrame. The method uses the HTTP API method
        `data_read` to retrieve the data.

        Example::

            from odsbox.con_i import ConI

            with ConI(
                url="https://MYSERVER/api",
                auth=("USER", "PASSWORD"),
            ) as con_i:
                submatrix_id = 1234
                df = con_i.bulk.data_read(submatrix_id, ["Time", "Co*"])

        Args:
            submatrix_iid: The ID of the submatrix to load.
            column_patterns: List of column name patterns to filter the columns.
                If None, all columns are loaded. `*?` is used as a wildcard.
            column_patterns_case_insensitive: Whether to treat column name patterns as case insensitive.
            date_as_timestamp: Whether to treat date columns as timestamps.
            set_independent_as_index: Whether to set the independent column as the index.
            values_start: Zero-based starting index for the values to be processed. Used for chunk loading.
            values_limit: Maximum number of values to be retrieved in this chunk. 0 means all remaining values.
            raise_on_partial_result: If True, raise
                :class:`~odsbox.datamatrices_to_pandas.PartialResultError` when the server
                returns a partial result instead of returning a truncated DataFrame.
                Defaults to False to preserve existing behavior.
            valid_flag: Legacy parameter. Non-None values raise TypeError; use
                ``use_flags`` for the corrected validity semantics.
            use_flags: Quality-filter bitmask. For a nonzero mask, values whose flags
                have no matching bits are replaced with a missing value (``pd.NA``,
                or ``NaN`` for floating point columns). ``True`` uses mask 15;
                ``False``, ``None``, and integer 0 disable filtering and flag loading.

        Returns:
            The Pandas DataFrame contains one column per local column, named after the local
            column name. ``df.attrs["unit_names"]`` is set to a ``dict[str, str]`` mapping
            each column name to its unit name (empty string when the unit id is unknown or zero).
            ``df.attrs["partial_result"]`` is set to the ``partial_result`` flag reported by
            the server (see :func:`~odsbox.datamatrices_to_pandas.to_pandas`).

        Raises:
            TypeError: If ``valid_flag`` is not None.
            requests.HTTPError: If access fails.
            odsbox.datamatrices_to_pandas.PartialResultError: If ``raise_on_partial_result``
                is True and the server could not return all matching data in this response.
        """

        _reject_legacy_valid_flag(valid_flag)
        conditions = {"submatrix": submatrix_iid}
        BulkReader.add_column_filters(conditions, column_patterns, column_patterns_case_insensitive)

        localcolumn_df = self.query(
            localcolumn_jaquel_condition=conditions,
            date_as_timestamp=date_as_timestamp,
            values_start=values_start,
            values_limit=values_limit,
            raise_on_partial_result=raise_on_partial_result,
            load_flags=bool(use_flags),
        )

        # Create DataFrame from column data
        rv: pd.DataFrame = self._create_dataframe_from_localcolumns(use_flags, localcolumn_df)
        rv.attrs["unit_names"] = localcolumn_df.attrs.get("unit_names", {})
        rv.attrs["partial_result"] = bool(localcolumn_df.attrs.get("partial_result", False))

        # Set independent column as index if requested
        if set_independent_as_index:
            independent_mask = localcolumn_df["independent"].fillna(False).astype(bool)
            if independent_mask.sum() == 1:
                independent_name = localcolumn_df.loc[independent_mask, "name"].iloc[0]
                rv.set_index(independent_name, inplace=True)

        return rv

    @staticmethod
    def _create_dataframe_from_localcolumns(use_flags: int | bool | None, localcolumn_df: pd.DataFrame) -> pd.DataFrame:
        if "flags" in localcolumn_df.columns and use_flags:
            mask_value: int = 15 if use_flags is True else use_flags
            columns_data: dict[str, Any] = {}
            names = localcolumn_df["name"].tolist()
            values_list = localcolumn_df["values"].tolist()
            flags_col = localcolumn_df.get("flags", None)
            flags_list = flags_col.tolist() if flags_col is not None else [None] * len(names)

            for name, values, flags in zip(names, values_list, flags_list):
                if flags is not None and len(flags) > 0:
                    flags_array = np.asarray(flags, dtype=int)
                    if len(flags_array) != len(values):
                        # servers may return flags in the same compact form used for implicit/raw
                        # sequence representations (e.g. 2 samples for implicit_linear); a single
                        # repeated flag value applies to every row, anything else can't be aligned
                        unique_flags = np.unique(flags_array)
                        if len(unique_flags) != 1:
                            raise ValueError(
                                f"'flags' length {len(flags_array)} does not match 'values' length "
                                f"{len(values)} for column '{name}' and cannot be aligned."
                            )
                        flags_array = np.full(len(values), unique_flags[0])
                    invalid_mask = (flags_array & mask_value) == 0
                    if invalid_mask.any():
                        values = ensure_nullable_dtype(pd.Series(values))
                        values.loc[invalid_mask] = pd.NA
                columns_data[name] = values
            rv = pd.DataFrame(columns_data)
        else:
            rv = pd.DataFrame(dict(zip(localcolumn_df["name"], localcolumn_df["values"])))
        return rv

    def valuematrix_read(
        self,
        submatrix_iid: int,
        column_patterns: list[str] | None = None,
        date_as_timestamp: bool = True,
        values_start: int = 0,
        values_limit: int = 0,
        *,
        raise_on_partial_result: bool = False,
        valid_flag: int | bool | None = None,
        use_flags: int | bool | None = None,
    ) -> pd.DataFrame:
        """
        Loads an ASAM ODS SubMatrix and returns it as a pandas DataFrame.

        Example::

            from odsbox.con_i import ConI

            with ConI(
                url="https://MYSERVER/api",
                auth=("USER", "PASSWORD"),
            ) as con_i:
                submatrix_id = 1234
                df = con_i.bulk.valuematrix_read(submatrix_id, ["Time", "Co*"])

        Args:
            submatrix_iid: The ID of the submatrix to load.
            column_patterns: List of column name patterns to filter the columns.
                If None, all columns are loaded. `*?` is used as a wildcard.
            date_as_timestamp: Whether to treat date columns as timestamps.
            values_start: Zero-based starting index for the values to be processed. Used for chunk loading.
            values_limit: Maximum number of values to be retrieved in this chunk. 0 means all remaining values.
            raise_on_partial_result: If True, raise
                :class:`~odsbox.datamatrices_to_pandas.PartialResultError` when the server
                returns a partial result instead of returning a truncated DataFrame.
                Defaults to False to preserve existing behavior.
            valid_flag: Legacy parameter. Non-None values raise TypeError; use
                ``use_flags`` for the corrected validity semantics.
            use_flags: Quality-filter bitmask. For a nonzero mask, values whose flags
                have no matching bits are replaced with a missing value (``pd.NA``,
                or ``NaN`` for floating point columns). ``True`` uses mask 15;
                ``False``, ``None``, and integer 0 disable filtering and flag loading.

        Returns:
            The Pandas DataFrame contains one column per local column, named after the local
            column name. ``df.attrs["unit_names"]`` is set to a ``dict[str, str]`` mapping
            each column name to its unit name (empty string when the unit id is unknown or zero).
            ``df.attrs["partial_result"]`` is set to the ``partial_result`` flag reported by
            the server (see :func:`~odsbox.datamatrices_to_pandas.to_pandas`).

        Raises:
            TypeError: If ``valid_flag`` is not None.
            requests.HTTPError: If access fails.
            odsbox.datamatrices_to_pandas.PartialResultError: If ``raise_on_partial_result``
                is True and the server could not return all matching data in this response.
        """
        _reject_legacy_valid_flag(valid_flag)
        sm_e = self.__con_i.mc.entity_by_base_name("AoSubmatrix")
        lc_e = self.__con_i.mc.entity_by_base_name("AoLocalColumn")
        name_patterns = column_patterns or ["*"]
        attribute_base_names = ["name", "values"]
        if use_flags and self.__con_i.mc.attribute_no_throw("AoLocalColumn", "flags") is not None:
            attribute_base_names.append("flags")

        attributes = [
            self.__con_i.mc.attribute_by_base_name(lc_e, base_name).name for base_name in attribute_base_names
        ]

        raw_dms = self.__con_i.valuematrix_read(
            ValueMatrixRequestStruct(
                aid=sm_e.aid,
                iid=submatrix_iid,
                columns=[ValueMatrixRequestStruct.ColumnItem(name=name_pattern) for name_pattern in name_patterns],
                attributes=attributes,
                mode=ValueMatrixRequestStruct.ModeEnum.MO_CALCULATED,
                values_start=values_start,
                values_limit=values_limit,
            )
        )
        unit_names = self._extract_unit_names(raw_dms)
        df = to_pandas(
            raw_dms,
            date_as_timestamp=date_as_timestamp,
            prefer_np_array_for_unknown=True,
            raise_on_partial_result=raise_on_partial_result,
        )
        del raw_dms  # free memory
        partial_result = bool(df.attrs.get("partial_result", False))
        df.columns = pd.Index(attribute_base_names)
        rv = self._create_dataframe_from_localcolumns(use_flags, df)
        self._attach_unit_attr(rv, df["name"], unit_names)
        rv.attrs["partial_result"] = partial_result
        return rv

    def _attach_unit_attr(self, df: pd.DataFrame, column_names: pd.Series, unit_names: list[str]) -> None:
        """
        Attach a ``unit_names`` mapping to ``df.attrs``.

        Sets ``df.attrs["unit_names"]`` to a ``dict`` mapping each name in *column_names* to the
        corresponding entry in *unit_names*.  Nothing is written when *unit_names* is empty or its
        length does not match *column_names* (a warning is logged in case of an unexpected error).

        Args:
            df: The DataFrame to annotate.
            column_names: Series of column names in the same order as *unit_names*.
            unit_names: Unit name for each column (empty string for unknown units).
        """
        try:
            if unit_names and len(column_names) == len(unit_names):
                df.attrs["unit_names"] = dict(zip(column_names.values, unit_names))
        except Exception as e:
            self._log.warning(f"Failed to attach unit names: {e}")

    def _extract_unit_names(self, data_matrices: DataMatrices) -> list[str]:
        """
        Extract unit names for the columns in the provided data matrices.

        Args:
            data_matrices: The data matrices containing the columns for which to extract unit names.

        Returns:
            A list of unit names corresponding to the columns.
        """
        unit_id_lookup = self.unit_name_lookup()
        column_unit_ids = extract_column_unit_ids(data_matrices)

        return [unit_id_lookup.get(unit_id, "") for unit_id in column_unit_ids]

    @staticmethod
    def add_column_filters(
        conditions: dict[str, Any],
        column_patterns: list[str] | None,
        column_patterns_case_insensitive: bool,
    ) -> None:
        """
        Add filter conditions for AoLocalColumn to match column patterns. This is just a helper method
        to create the Jaquel conditions for local columns names based on the column patterns.

        Args:
            conditions: The conditions dictionary to update.
            column_patterns: List of column name patterns to filter the columns.
                Wildcards `*` and `?` are supported.
            column_patterns_case_insensitive: Whether to treat column name patterns as case insensitive.
        """
        if not column_patterns:
            return

        inset_names: list[str] = []
        like_names: list[str] = []
        for p in column_patterns:
            if not p or p == "*":
                continue
            if "*" in p or "?" in p:
                like_names.append(p)
            else:
                inset_names.append(p)

        if not (inset_names or like_names):
            return

        opt = {"$options": "i"} if column_patterns_case_insensitive else {}

        clauses: list[dict[str, Any]] = []
        if inset_names:
            clauses.append({"name": {"$in": inset_names, **opt}})
        for like_name in like_names:
            clauses.append({"name": {"$like": like_name, **opt}})

        if len(clauses) == 1:
            conditions.update(clauses[0])
        else:
            conditions["$or"] = clauses
