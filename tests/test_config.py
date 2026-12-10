import pytest
from src.config import Config


def test_environment_isolation():
    dev = Config('retailtestdev', 'retail_dev')
    prod = Config('retailtestprod', 'retail_prod')
    assert dev.path('raw', 'customers') != prod.path('raw', 'customers')
    assert dev.table('sales') == 'retail_dev.sales_reporting.sales'


@pytest.mark.parametrize('account,catalog', [('Invalid!', 'retail_dev'), ('retailtestdev', 'invalid.catalog')])
def test_invalid_configuration(account, catalog):
    with pytest.raises(ValueError):
        Config(account, catalog)
