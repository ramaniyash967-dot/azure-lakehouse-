import pytest


@pytest.fixture(scope='session')
def spark():
    from common.spark import get_spark
    s = get_spark('tests')
    yield s
    s.stop()


@pytest.fixture(autouse=True)
def local_lake(tmp_path, monkeypatch):
    monkeypatch.delenv('LAKE_ACCOUNT', raising=False)
    monkeypatch.setenv('LAKE_LOCAL_ROOT', str(tmp_path))