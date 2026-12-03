import unittest

from features.exam_data_generator.exam_data_generator import dag, validate_exam_date
from support.date_values import DateValues


class ExamDataGeneratorTests(unittest.TestCase):
    def test_validate_exam_date_accepts_in_range_dates(self):
        validate_exam_date("20230601", "20231130")
        validate_exam_date("20230701", "20230731")
        validate_exam_date("20260101", "20260131")
        validate_exam_date("20261231", "20261231")

    def test_validate_exam_date_rejects_out_of_range_dates(self):
        with self.assertRaises(ValueError):
            validate_exam_date("20230531", "20230601")
        with self.assertRaises(ValueError):
            validate_exam_date("20261231", "20270101")

    def test_validate_exam_date_rejects_invalid_and_reversed_dates(self):
        with self.assertRaises(ValueError):
            validate_exam_date("20230230", "20230301")
        with self.assertRaises(ValueError):
            validate_exam_date("20230702", "20230701")

    def test_generation_task_retries_and_limits_concurrency(self):
        task = dag.get_task("실습_데이터_생성")
        self.assertEqual(task.retries, 3)
        self.assertEqual(task.max_active_tis_per_dag, 1)

    def test_get_date_list_is_inclusive_and_rejects_reversed_dates(self):
        self.assertEqual(
            DateValues.get_date_list("20230601", "20230603"),
            ["20230601", "20230602", "20230603"],
        )
        with self.assertRaises(ValueError):
            DateValues.get_date_list("20230603", "20230601")


if __name__ == "__main__":
    unittest.main()
