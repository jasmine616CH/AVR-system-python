"""Numeric conversion boundaries for the existing annotated business columns."""
from decimal import Decimal
import pytest
from server.module.vehicle.mapper.business_status_mapper import _decimal

@pytest.mark.parametrize("value,places,maximum,expected",[
    (None,"0.001","99999.999",None),
    (0,"0.01","100",Decimal("0.00")),
    (87.126,"0.01","100",Decimal("87.13")),
])
def test_business_numeric_rounding(value,places,maximum,expected):
    assert _decimal(value,places,maximum)==expected

@pytest.mark.parametrize("value",[-1,101,float("inf")])
def test_business_values_are_never_silently_clipped(value):
    with pytest.raises((ValueError,ArithmeticError)):
        _decimal(value,"0.01","100")
