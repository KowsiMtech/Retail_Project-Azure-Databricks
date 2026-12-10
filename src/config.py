from dataclasses import dataclass
import re

@dataclass(frozen=True)
class Config:
    account: str = 'stretailplatformdev001'
    catalog: str = 'retail_sales_v2_dev'
    scope: str = 'retail-dev-secrets'

    def __post_init__(self):
        if not re.fullmatch(r'[a-z0-9]{3,24}', self.account):
            raise ValueError('Invalid storage account')
        if not re.fullmatch(r'[a-z][a-z0-9_]*', self.catalog):
            raise ValueError('Invalid catalog')

    def path(self, container, suffix):
        if container not in ('raw', 'processed'):
            raise ValueError('Unsupported container')
        root = self.catalog
        return f'abfss://{container}@{self.account}.dfs.core.windows.net/{root}/{suffix}'

    def table(self, name):
        return f'{self.catalog}.sales_reporting.{name}'

