from unittest.mock import Mock, patch
import pytest
from src.audit import get_error_details, stage, MAX_ERROR_MESSAGE_LENGTH


class SparkConditionError(Exception):
    def getCondition(self):
        return 'TABLE_OR_VIEW_NOT_FOUND'


class SparkErrorClass(Exception):
    def getErrorClass(self):
        return 'UNRESOLVED_COLUMN'


@pytest.mark.parametrize('error,code', [(ValueError('Invalid customer identifier'), None), (SparkConditionError('Missing customer dimension'), 'TABLE_OR_VIEW_NOT_FOUND'), (SparkErrorClass('Missing ProductID'), 'UNRESOLVED_COLUMN')])
def test_exception_details(error, code):
    assert get_error_details(error) == (type(error).__name__, code, str(error))


def test_empty_message():
    assert get_error_details(RuntimeError())[2] == ''


def test_truncation():
    assert len(get_error_details(ValueError('Invalid sales quantity. ' * 500))[2]) == MAX_ERROR_MESSAGE_LENGTH


@pytest.mark.parametrize('message', ['password=synthetic-credential', 'AccountKey=synthetic-credential', 'Bearer synthetic-credential', 'sig=synthetic-credential', 'client_secret=synthetic-credential'])
def test_redaction(message):
    assert 'synthetic-credential' not in get_error_details(ValueError(message))[2]


@pytest.mark.parametrize('audit_failure', [False, True])
def test_original_exception_preserved(audit_failure):
    original = ValueError('Invalid sales quantity')
    with patch('src.audit.event', side_effect=[None, RuntimeError('Audit unavailable') if audit_failure else None]):
        with pytest.raises(ValueError) as caught:
            with stage(Mock(), Mock(), Mock(), 'retail-batch-001', 'transformation'):
                raise original
    assert caught.value is original


def test_micro_batch_audit():
    from src.audit import micro_batch
    with patch('src.audit.event') as record:
        with micro_batch(Mock(), Mock(), 'run', 'sales', 0, 'checkpoint', None):
            pass
        assert [c.args[4] for c in record.call_args_list] == ['STARTED', 'SUCCEEDED']
        assert all(c.kwargs['micro_batch_id'] == 0 and c.kwargs['query_id'] == 'checkpoint' for c in record.call_args_list)

def test_micro_batch_failure():
    from src.audit import micro_batch
    with patch('src.audit.event') as record:
        with pytest.raises(ValueError):
            with micro_batch(Mock(), Mock(), 'run', 'sales', 7, 'checkpoint', None):
                raise ValueError('bad payload')
        assert record.call_args.args[4] == 'FAILED'
        assert record.call_args.kwargs['micro_batch_id'] == 7
