import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from scipeds.data.completions import CompletionsQueryEngine, _normalize_unitids
from scipeds.data.enums import Grouping


class NormalizeUnitidsTests(unittest.TestCase):
    def test_none_stays_none(self):
        self.assertIsNone(_normalize_unitids(None))

    def test_list_is_unchanged(self):
        self.assertEqual(_normalize_unitids([1, 2, 3]), [1, 2, 3])

    def test_empty_list_is_none(self):
        self.assertIsNone(_normalize_unitids([]))

    def test_numpy_array_is_normalized(self):
        self.assertEqual(_normalize_unitids(np.array([1, 2, 3])), [1, 2, 3])

    def test_empty_numpy_array_is_none(self):
        self.assertIsNone(_normalize_unitids(np.array([], dtype=int)))

    def test_pandas_series_is_normalized(self):
        self.assertEqual(_normalize_unitids(pd.Series([1, 2, 3])), [1, 2, 3])

    def test_tuple_and_set_are_normalized(self):
        self.assertEqual(sorted(_normalize_unitids((1, 2, 3))), [1, 2, 3])
        self.assertEqual(sorted(_normalize_unitids({1, 2, 3})), [1, 2, 3])

    def test_numpy_ints_become_python_ints(self):
        normalized = _normalize_unitids(np.array([1, 2, 3]))
        self.assertTrue(all(type(unitid) is int for unitid in normalized))

    def test_zero_dimensional_array_raises_value_error(self):
        with self.assertRaises(ValueError):
            _normalize_unitids(np.array(5))

    def test_non_iterable_raises_value_error(self):
        with self.assertRaises(ValueError):
            _normalize_unitids(5)


class UnitidFilterQueryTests(unittest.TestCase):
    """The unitid filter must accept array-like inputs (issue #66)."""

    def setUp(self):
        test_db = Path(__file__).parents[0] / "assets" / "test.duckdb"
        self.engine = CompletionsQueryEngine(test_db)

    def _query(self, filter_unitids):
        return self.engine._format_query(
            grouping=Grouping.gender,
            agg_type="field",
            field_group_cols=Grouping.gender.grouping_columns,
            field_total_cols=[],
            group_total_cols=Grouping.gender.grouping_columns,
            total_cols=[],
            unitids=filter_unitids,
        )

    def test_numpy_array_produces_the_same_query_as_a_list(self):
        self.assertEqual(self._query(np.array([1, 2])), self._query([1, 2]))

    def test_none_produces_no_unitid_filter(self):
        self.assertNotIn("AND unitid IN", self._query(None))

    def test_empty_array_produces_no_unitid_filter(self):
        self.assertNotIn("AND unitid IN", self._query(np.array([], dtype=int)))

    def test_numpy_array_produces_a_unitid_filter(self):
        self.assertIn("AND unitid IN (1, 2)", self._query(np.array([1, 2])))


if __name__ == "__main__":
    unittest.main()
