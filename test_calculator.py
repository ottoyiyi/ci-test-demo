# test_calculator.py
import unittest

from calculator import add, divide, multiply, subtract


class TestAdd(unittest.TestCase):
    """加法測試集"""

    def test_positive_integers(self):
        self.assertEqual(add(2, 3), 5)

    def test_negative_integers(self):
        self.assertEqual(add(-1, -4), -5)

    def test_floating_point(self):
        self.assertAlmostEqual(add(0.1, 0.2), 0.3, places=7)


class TestSubtract(unittest.TestCase):
    """減法測試集"""

    def test_positive_result(self):
        self.assertEqual(subtract(5, 2), 3)

    def test_negative_result(self):
        self.assertEqual(subtract(2, 5), -3)

    def test_subtract_zero(self):
        self.assertEqual(subtract(7, 0), 7)


class TestMultiply(unittest.TestCase):
    """乘法測試集"""

    def test_positive_numbers(self):
        self.assertEqual(multiply(3, 4), 12)

    def test_multiply_by_zero(self):
        self.assertEqual(multiply(99, 0), 0)

    def test_negative_and_positive(self):
        self.assertEqual(multiply(-2, 3), -6)


class TestDivide(unittest.TestCase):
    """除法測試集"""

    def test_normal_division(self):
        self.assertEqual(divide(10, 2), 5)

    def test_float_result(self):
        self.assertEqual(divide(5, 2), 2.5)

    def test_divide_by_zero_raises_exception(self):
        # 測試除以 0 是否會正確拋出 ValueError 異常
        with self.assertRaises(ValueError):
            divide(10, 0)


if __name__ == "__main__":
    unittest.main()